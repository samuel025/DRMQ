package drmq

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/samuel025/DRMQ/drmq-go-client/protocol"
	"google.golang.org/protobuf/proto"
)

func authHandler(t *testing.T, want string, calls *atomic.Int32, got *atomic.Value) func(*pb.MessageEnvelope) *pb.MessageEnvelope {
	return func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		calls.Add(1)
		var req pb.AuthRequest
		if err := proto.Unmarshal(env.Payload, &req); err != nil {
			t.Errorf("bad auth request: %v", err)
		}
		got.Store(req.Token)
		resp := &pb.AuthResponse{Success: req.Token == want}
		if !resp.Success {
			resp.ErrorMessage = "invalid token"
		}
		return &pb.MessageEnvelope{Type: pb.MessageType_AUTH_RESPONSE, Payload: mustMarshal(t, resp)}
	}
}

func TestConsumer_SendsTheTokenFirstWhenConfigured(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	var calls atomic.Int32
	var got atomic.Value
	mb.onMessage(pb.MessageType_AUTH_REQUEST, authHandler(t, "s3cret", &calls, &got))

	c, _ := NewConsumer(ConsumerConfig{BootstrapServers: mb.addr, ConsumerGroup: "g", AuthToken: "s3cret", Logger: testLogger})
	defer c.Close()
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if calls.Load() != 1 || got.Load() != "s3cret" {
		t.Fatalf("expected one auth request carrying the token, got %d (%v)", calls.Load(), got.Load())
	}
}

func TestConsumer_SendsNoAuthRequestWithoutAToken(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	var calls atomic.Int32
	var got atomic.Value
	mb.onMessage(pb.MessageType_AUTH_REQUEST, authHandler(t, "x", &calls, &got))

	c, _ := NewConsumer(ConsumerConfig{BootstrapServers: mb.addr, ConsumerGroup: "g", Logger: testLogger})
	defer c.Close()
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("a client with no token must not send an auth request, sent %d", calls.Load())
	}
}

func TestConsumer_AWrongTokenFailsWithoutRetrying(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	var calls atomic.Int32
	var got atomic.Value
	mb.onMessage(pb.MessageType_AUTH_REQUEST, authHandler(t, "right", &calls, &got))

	c, _ := NewConsumer(ConsumerConfig{BootstrapServers: mb.addr, ConsumerGroup: "g", AuthToken: "wrong", Logger: testLogger})
	defer c.Close()
	err := c.Connect()
	if !errors.Is(err, ErrAuthenticationFailed) {
		t.Fatalf("expected ErrAuthenticationFailed, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("a refused token must not be retried, broker saw %d attempts", calls.Load())
	}
}

func TestProducer_SendsTheTokenAndAWrongTokenFailsWithoutRetrying(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	var calls atomic.Int32
	var got atomic.Value
	mb.onMessage(pb.MessageType_AUTH_REQUEST, authHandler(t, "right", &calls, &got))

	good, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, AuthToken: "right", Logger: testLogger})
	if err := good.Connect(); err != nil {
		t.Fatalf("Connect with the right token: %v", err)
	}
	good.Close()
	if got.Load() != "right" {
		t.Fatalf("broker did not receive the token: %v", got.Load())
	}

	calls.Store(0)
	bad, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, AuthToken: "wrong", Logger: testLogger})
	defer bad.Close()
	if err := bad.Connect(); !errors.Is(err, ErrAuthenticationFailed) {
		t.Fatalf("expected ErrAuthenticationFailed, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("a refused token must not be retried, broker saw %d attempts", calls.Load())
	}
}

// selfSignedServer starts a TLS listener whose certificate is valid for 127.0.0.1 and returns its address and the
// certificate pool that trusts it.
func selfSignedServer(t *testing.T) (string, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				buf := make([]byte, 1)
				_, _ = conn.Read(buf) // complete the handshake, then wait for the client to go away
			}()
		}
	}()
	return ln.Addr().String(), pool
}

func TestConsumer_TLSConnectsToATrustedServerAndRefusesAnUntrustedOne(t *testing.T) {
	addr, pool := selfSignedServer(t)

	trusting, _ := NewConsumer(ConsumerConfig{BootstrapServers: addr, ConsumerGroup: "g",
		TLSConfig: &tls.Config{RootCAs: pool}, Logger: testLogger})
	defer trusting.Close()
	if err := trusting.Connect(); err != nil {
		t.Fatalf("a client that trusts the certificate should connect: %v", err)
	}

	// A client with a TLS config that does not trust the self-signed certificate must refuse to connect.
	untrusting := security{tlsConfig: &tls.Config{}}
	if _, err := untrusting.dial(addr, "127.0.0.1", time.Second); err == nil {
		t.Fatal("a client that does not trust the certificate must refuse to connect")
	}
}
