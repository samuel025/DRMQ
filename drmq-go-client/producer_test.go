package drmq

import (
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/samuel025/DRMQ/drmq-go-client/protocol"
	"google.golang.org/protobuf/proto"
)

func TestProducer_ConnectAndClose(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	producer, err := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	if err := producer.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	producer.Close()
}

func TestProducer_SendString(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		var req pb.ProduceBatchRequest
		proto.Unmarshal(env.Payload, &req)

		if req.Topic != "test-topic" {
			t.Errorf("expected topic 'test-topic', got %q", req.Topic)
		}

		resp := &pb.ProduceBatchResponse{
			Success:    true,
			BaseOffset: 0,
			Count:      int32(len(req.Entries)),
		}
		return &pb.MessageEnvelope{
			Type:          pb.MessageType_PRODUCE_BATCH_RESPONSE,
			Payload:       mustMarshal(t, resp),
			CorrelationId: env.CorrelationId,
		}
	})

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})
	defer producer.Close()
	producer.Connect()

	future := producer.SendString("test-topic", "hello world")
	result, err := future.GetWithTimeout(5 * time.Second)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if !result.Success {
		t.Fatalf("expected success, got error: %s", result.ErrorMessage)
	}
	if result.Offset != 0 {
		t.Errorf("expected offset 0, got %d", result.Offset)
	}
}

func TestProducer_SendWithKey(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	var receivedKey string
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		var req pb.ProduceBatchRequest
		proto.Unmarshal(env.Payload, &req)

		if len(req.Entries) > 0 && req.Entries[0].Key != nil {
			receivedKey = *req.Entries[0].Key
		}

		resp := &pb.ProduceBatchResponse{
			Success:    true,
			BaseOffset: 10,
			Count:      int32(len(req.Entries)),
		}
		return &pb.MessageEnvelope{
			Type:          pb.MessageType_PRODUCE_BATCH_RESPONSE,
			Payload:       mustMarshal(t, resp),
			CorrelationId: env.CorrelationId,
		}
	})

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})
	defer producer.Close()
	producer.Connect()

	future := producer.SendWithKey("test-topic", []byte("data"), "user-123")
	result, err := future.GetWithTimeout(5 * time.Second)
	if err != nil {
		t.Fatalf("SendWithKey: %v", err)
	}
	if !result.Success {
		t.Fatalf("expected success")
	}
	if result.Offset != 10 {
		t.Errorf("expected offset 10, got %d", result.Offset)
	}
	if receivedKey != "user-123" {
		t.Errorf("expected key 'user-123', got %q", receivedKey)
	}
}

func TestProducer_SendMultipleMessages(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		var req pb.ProduceBatchRequest
		proto.Unmarshal(env.Payload, &req)

		resp := &pb.ProduceBatchResponse{
			Success:    true,
			BaseOffset: 100,
			Count:      int32(len(req.Entries)),
		}
		return &pb.MessageEnvelope{
			Type:          pb.MessageType_PRODUCE_BATCH_RESPONSE,
			Payload:       mustMarshal(t, resp),
			CorrelationId: env.CorrelationId,
		}
	})

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		LingerMs:         50,
		Logger:           testLogger,
	})
	defer producer.Close()
	producer.Connect()

	futures := make([]*SendFuture, 5)
	for i := 0; i < 5; i++ {
		futures[i] = producer.SendString("test-topic", "msg")
	}

	for i, f := range futures {
		result, err := f.GetWithTimeout(5 * time.Second)
		if err != nil {
			t.Fatalf("msg[%d]: %v", i, err)
		}
		if !result.Success {
			t.Errorf("msg[%d]: expected success", i)
		}
	}
}

func TestProducer_SendAtomic(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	mb.onMessage(pb.MessageType_ATOMIC_PRODUCE_REQUEST, func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		var req pb.AtomicProduceRequest
		proto.Unmarshal(env.Payload, &req)

		if len(req.Slices) < 2 {
			t.Errorf("expected at least 2 slices, got %d", len(req.Slices))
		}

		baseOffsets := make(map[string]int64)
		for _, slice := range req.Slices {
			baseOffsets[slice.Topic] = 50
		}

		resp := &pb.AtomicProduceResponse{
			Success:     true,
			BaseOffsets: baseOffsets,
		}
		return &pb.MessageEnvelope{
			Type:          pb.MessageType_ATOMIC_PRODUCE_RESPONSE,
			Payload:       mustMarshal(t, resp),
			CorrelationId: env.CorrelationId,
		}
	})

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})
	defer producer.Close()
	producer.Connect()

	future := producer.SendAtomic(map[string][]byte{
		"orders":   []byte(`{"id":"1"}`),
		"payments": []byte(`{"id":"2"}`),
	})

	offsets, err := future.GetWithTimeout(5 * time.Second)
	if err != nil {
		t.Fatalf("SendAtomic: %v", err)
	}

	if offsets["orders"] != 50 {
		t.Errorf("orders offset: got %d, want 50", offsets["orders"])
	}
	if offsets["payments"] != 50 {
		t.Errorf("payments offset: got %d, want 50", offsets["payments"])
	}
}

func TestProducer_SendAtomicRequiresAtLeast2Topics(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})
	defer producer.Close()

	future := producer.SendAtomic(map[string][]byte{
		"only-one": []byte("data"),
	})

	_, err := future.GetWithTimeout(1 * time.Second)
	if err == nil {
		t.Fatal("expected error for single-topic atomic send")
	}
}

func TestProducer_PayloadTooLarge(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})
	defer producer.Close()

	bigPayload := make([]byte, 11*1024*1024)
	future := producer.Send("test-topic", bigPayload)

	_, err := future.GetWithTimeout(1 * time.Second)
	if err == nil {
		t.Fatal("expected error for oversized payload")
	}
}

func TestProducer_ProduceError(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		resp := &pb.ProduceBatchResponse{
			Success:      false,
			ErrorMessage: "disk full",
			ErrorCode:    pb.ErrorCode_UNKNOWN_ERROR,
		}
		return &pb.MessageEnvelope{
			Type:          pb.MessageType_PRODUCE_BATCH_RESPONSE,
			Payload:       mustMarshal(t, resp),
			CorrelationId: env.CorrelationId,
		}
	})

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
		DeliveryTimeout:  300 * time.Millisecond,
	})
	defer producer.Close()
	producer.Connect()

	future := producer.SendString("test-topic", "test")
	_, err := future.GetWithTimeout(5 * time.Second)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("expected the broker's error to reach the caller, got %v", err)
	}
}

func TestProducer_IsConnected(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()

	producer, _ := NewProducer(ProducerConfig{
		BootstrapServers: mb.addr,
		Logger:           testLogger,
	})

	if producer.IsConnected() {
		t.Error("should not be connected before Connect()")
	}

	producer.Connect()
	if !producer.IsConnected() {
		t.Error("should be connected after Connect()")
	}

	producer.Close()
}

func TestSendFuture_Get(t *testing.T) {
	f := newSendFuture()
	go func() {
		time.Sleep(50 * time.Millisecond)
		f.complete(SendResult{Success: true, Offset: 99})
	}()

	result, err := f.Get()
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if result.Offset != 99 {
		t.Errorf("expected offset 99, got %d", result.Offset)
	}
}

func TestSendFuture_GetWithTimeout_Success(t *testing.T) {
	f := newSendFuture()
	go func() {
		time.Sleep(10 * time.Millisecond)
		f.complete(SendResult{Success: true, Offset: 7})
	}()

	result, err := f.GetWithTimeout(1 * time.Second)
	if err != nil {
		t.Fatalf("GetWithTimeout: %v", err)
	}
	if result.Offset != 7 {
		t.Errorf("expected offset 7, got %d", result.Offset)
	}
}

func TestSendFuture_GetWithTimeout_Timeout(t *testing.T) {
	f := newSendFuture()

	_, err := f.GetWithTimeout(50 * time.Millisecond)
	if err == nil {
		t.Fatal("expected timeout error")
	}
}

func TestSendFuture_Fail(t *testing.T) {
	f := newSendFuture()
	go func() {
		f.fail(fmt.Errorf("something broke"))
	}()

	_, err := f.Get()
	if err == nil {
		t.Fatal("expected error")
	}
	if err.Error() != "something broke" {
		t.Errorf("got error %q", err)
	}
}

func TestAtomicSendFuture_Get(t *testing.T) {
	f := newAtomicSendFuture()
	go func() {
		f.complete(map[string]int64{"topic-a": 1, "topic-b": 2})
	}()

	offsets, err := f.Get()
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if offsets["topic-a"] != 1 || offsets["topic-b"] != 2 {
		t.Errorf("unexpected offsets: %v", offsets)
	}
}

func TestAtomicSendFuture_GetWithTimeout_Timeout(t *testing.T) {
	f := newAtomicSendFuture()
	_, err := f.GetWithTimeout(50 * time.Millisecond)
	if err == nil {
		t.Fatal("expected timeout error")
	}
}

func TestIsNotLeaderError(t *testing.T) {
	if !isNotLeaderError(pb.ErrorCode_NOT_LEADER, "") {
		t.Error("should detect NOT_LEADER error code")
	}
	if !isNotLeaderError(pb.ErrorCode_NONE, "NOT_LEADER:host:9092") {
		t.Error("should detect NOT_LEADER in message")
	}
	if isNotLeaderError(pb.ErrorCode_NONE, "some other error") {
		t.Error("should not flag non-NOT_LEADER errors")
	}
	if isNotLeaderError(pb.ErrorCode_UNKNOWN_ERROR, "disk full") {
		t.Error("should not flag UNKNOWN_ERROR without NOT_LEADER")
	}
}

type seenRequest struct{ producerID, firstSeq int64 }

func batchResponder(t *testing.T, failFirst int, seen chan<- seenRequest) func(*pb.MessageEnvelope) *pb.MessageEnvelope {
	calls := 0
	return func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		var req pb.ProduceBatchRequest
		proto.Unmarshal(env.Payload, &req)
		seen <- seenRequest{req.ProducerId, req.FirstSequence}
		calls++
		resp := &pb.ProduceBatchResponse{Success: true, BaseOffset: 0, Count: int32(len(req.Entries))}
		if calls <= failFirst {
			resp = &pb.ProduceBatchResponse{Success: false, ErrorMessage: "Raft batch proposal timed out; entry may still commit", ErrorCode: pb.ErrorCode_UNKNOWN_ERROR}
		}
		return &pb.MessageEnvelope{Type: pb.MessageType_PRODUCE_BATCH_RESPONSE, Payload: mustMarshal(t, resp), CorrelationId: env.CorrelationId}
	}
}

func TestProducer_ResendCarriesTheSameProducerIDAndSequence(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	seen := make(chan seenRequest, 16)
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, batchResponder(t, 1, seen))

	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger})
	defer producer.Close()
	producer.Connect()

	if _, err := producer.SendString("t", "hello").GetWithTimeout(5 * time.Second); err != nil {
		t.Fatalf("the resend should have succeeded: %v", err)
	}
	first, second := <-seen, <-seen
	if first.producerID == 0 || first.firstSeq != 1 {
		t.Fatalf("first attempt should be numbered 1 under a producer id, got %+v", first)
	}
	if first != second {
		t.Fatalf("the resend must carry the same numbers: first %+v, resend %+v", first, second)
	}
}

func TestProducer_MessagesAreNumberedInOrderPerTopic(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	seen := make(chan seenRequest, 16)
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, batchResponder(t, 0, seen))

	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger})
	defer producer.Close()
	producer.Connect()

	for i := 0; i < 3; i++ {
		if _, err := producer.SendString("t", "m").GetWithTimeout(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	a, b, c := <-seen, <-seen, <-seen
	if a.producerID != b.producerID || b.producerID != c.producerID || a.firstSeq != 1 || b.firstSeq != 2 || c.firstSeq != 3 {
		t.Fatalf("expected sequences 1,2,3 under one id, got %+v %+v %+v", a, b, c)
	}
}

func TestProducer_DisableIdempotenceSendsNoNumbers(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	seen := make(chan seenRequest, 16)
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, batchResponder(t, 0, seen))

	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger, DisableIdempotence: true})
	defer producer.Close()
	producer.Connect()
	if _, err := producer.SendString("t", "m").GetWithTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if got := <-seen; got.producerID != 0 || got.firstSeq != 0 {
		t.Fatalf("expected no producer id or sequence, got %+v", got)
	}
}

type seenEntry struct{ requestProducerID, requestFirstSeq, entryProducerID, entrySeq int64 }

func entryResponder(t *testing.T, failFirst int, seen chan<- []seenEntry) func(*pb.MessageEnvelope) *pb.MessageEnvelope {
	calls := 0
	return func(env *pb.MessageEnvelope) *pb.MessageEnvelope {
		var req pb.ProduceBatchRequest
		proto.Unmarshal(env.Payload, &req)
		var entries []seenEntry
		for _, e := range req.Entries {
			entries = append(entries, seenEntry{req.ProducerId, req.FirstSequence, e.ProducerId, e.Sequence})
		}
		seen <- entries
		calls++
		resp := &pb.ProduceBatchResponse{Success: true, BaseOffset: 0, Count: int32(len(req.Entries))}
		if calls <= failFirst {
			resp = &pb.ProduceBatchResponse{Success: false, ErrorMessage: "Raft batch proposal timed out; entry may still commit", ErrorCode: pb.ErrorCode_UNKNOWN_ERROR}
		}
		return &pb.MessageEnvelope{Type: pb.MessageType_PRODUCE_BATCH_RESPONSE, Payload: mustMarshal(t, resp), CorrelationId: env.CorrelationId}
	}
}

func TestDerivedProducerID_MatchesTheJavaClient(t *testing.T) {
	cases := map[string]int64{
		"billing:orders":     -7165562714835557733,
		"pipe-group:pipe-in": -330570195072257899,
		"a":                  -5808556873153909620,
		"":                   -3750763034362895579,
		"ünï:©":              -4700164551221607007,
	}
	for source, want := range cases {
		if got := DerivedProducerID(source); got != want {
			t.Errorf("DerivedProducerID(%q) = %d, want %d", source, got, want)
		}
	}
}

func TestProducer_SendDerivedNumbersTheOutputByTheInputOffset(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	seen := make(chan []seenEntry, 16)
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, entryResponder(t, 0, seen))

	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger})
	defer producer.Close()
	producer.Connect()

	if _, err := producer.SendDerived("out", []byte("x"), "", "billing:orders", 41).GetWithTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	got := (<-seen)[0]
	if got.entryProducerID != DerivedProducerID("billing:orders") || got.entrySeq != 42 {
		t.Fatalf("entry should carry the derived id and offset+1, got %+v", got)
	}
	if got.requestProducerID != 0 || got.requestFirstSeq != 0 {
		t.Fatalf("a request of derived entries carries no request-level numbers, got %+v", got)
	}
}

func TestProducer_SendDerivedResendKeepsTheSameStamp(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	seen := make(chan []seenEntry, 16)
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, entryResponder(t, 1, seen))

	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger})
	defer producer.Close()
	producer.Connect()

	if _, err := producer.SendDerived("out", []byte("x"), "", "src", 7).GetWithTimeout(5 * time.Second); err != nil {
		t.Fatalf("the resend should have succeeded: %v", err)
	}
	first, second := (<-seen)[0], (<-seen)[0]
	if first != second || first.entrySeq != 8 {
		t.Fatalf("the resend must carry the same stamp: first %+v, resend %+v", first, second)
	}
}

func TestProducer_PlainMessagesBesideDerivedOnesAreStillNumbered(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	seen := make(chan []seenEntry, 16)
	mb.onMessage(pb.MessageType_PRODUCE_BATCH_REQUEST, entryResponder(t, 0, seen))

	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger, LingerMs: 50})
	defer producer.Close()
	producer.Connect()

	f1 := producer.SendDerived("out", []byte("d"), "", "src", 3)
	f2 := producer.SendString("out", "p")
	for _, f := range []*SendFuture{f1, f2} {
		if _, err := f.GetWithTimeout(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	derived, plain := 0, 0
	for len(seen) > 0 {
		for _, e := range <-seen {
			switch {
			case e.entryProducerID == DerivedProducerID("src") && e.entrySeq == 4:
				derived++
			case e.entryProducerID > 0 && e.entrySeq == 1:
				plain++
			default:
				t.Fatalf("unexpected entry %+v", e)
			}
		}
	}
	if derived != 1 || plain != 1 {
		t.Fatalf("expected one derived and one plain numbered entry, got %d and %d", derived, plain)
	}
}

func TestProducer_SendDerivedRejectsANegativeOffset(t *testing.T) {
	mb := newMockBroker(t)
	defer mb.close()
	producer, _ := NewProducer(ProducerConfig{BootstrapServers: mb.addr, Logger: testLogger})
	defer producer.Close()
	producer.Connect()
	if _, err := producer.SendDerived("out", []byte("x"), "", "src", -1).GetWithTimeout(time.Second); err == nil {
		t.Fatal("a negative sourceOffset must be refused")
	}
}
