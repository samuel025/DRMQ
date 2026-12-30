package drmq

import (
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	pb "github.com/samuel025/DRMQ/drmq-go-client/protocol"
	"google.golang.org/protobuf/proto"
)

// ErrAuthenticationFailed is returned when the broker refuses the token. The same token will be refused by every
// broker, so connection attempts stop instead of retrying.
var ErrAuthenticationFailed = errors.New("authentication failed")

const handshakeTimeout = 10 * time.Second

// security holds the optional TLS and token settings for a producer or consumer.
type security struct {
	tlsConfig *tls.Config
	token     string
}

// dial connects to host:port. With TLS configured the connection is upgraded and the server certificate must be
// valid for host (unless the config sets its own ServerName). With a token configured it is sent as the first
// message, as the broker requires.
func (s security) dial(addr, host string, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}

	if s.tlsConfig != nil {
		cfg := s.tlsConfig
		if cfg.ServerName == "" {
			cfg = cfg.Clone()
			cfg.ServerName = host
		}
		tlsConn := tls.Client(conn, cfg)
		_ = tlsConn.SetDeadline(time.Now().Add(handshakeTimeout))
		if err := tlsConn.Handshake(); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("tls handshake with %s: %w", addr, err)
		}
		_ = tlsConn.SetDeadline(time.Time{})
		conn = tlsConn
	}

	if s.token != "" {
		if err := authenticate(conn, s.token); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

func authenticate(conn net.Conn, token string) error {
	_ = conn.SetDeadline(time.Now().Add(handshakeTimeout))
	defer func() { _ = conn.SetDeadline(time.Time{}) }()

	payload, err := proto.Marshal(&pb.AuthRequest{Token: token})
	if err != nil {
		return fmt.Errorf("marshal auth request: %w", err)
	}
	data, err := proto.Marshal(&pb.MessageEnvelope{Type: pb.MessageType_AUTH_REQUEST, Payload: payload})
	if err != nil {
		return fmt.Errorf("marshal auth envelope: %w", err)
	}
	frame := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(frame, uint32(len(data)))
	copy(frame[4:], data)
	if _, err := conn.Write(frame); err != nil {
		return fmt.Errorf("send auth request: %w", err)
	}

	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return fmt.Errorf("read auth response: %w", err)
	}
	length := binary.BigEndian.Uint32(header)
	if length > 1<<20 {
		return fmt.Errorf("%w: unexpected reply from the broker", ErrAuthenticationFailed)
	}
	reply := make([]byte, length)
	if _, err := io.ReadFull(conn, reply); err != nil {
		return fmt.Errorf("read auth response: %w", err)
	}
	var env pb.MessageEnvelope
	if err := proto.Unmarshal(reply, &env); err != nil {
		return fmt.Errorf("unmarshal auth response: %w", err)
	}
	if env.Type != pb.MessageType_AUTH_RESPONSE {
		return fmt.Errorf("%w: the broker does not support authentication", ErrAuthenticationFailed)
	}
	var resp pb.AuthResponse
	if err := proto.Unmarshal(env.Payload, &resp); err != nil {
		return fmt.Errorf("unmarshal auth response: %w", err)
	}
	if !resp.Success {
		msg := resp.ErrorMessage
		if msg == "" {
			msg = "invalid token"
		}
		return fmt.Errorf("%w: %s", ErrAuthenticationFailed, msg)
	}
	return nil
}
