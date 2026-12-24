package plugin

import (
	"context"
	"math"
	"testing"
	"time"

	knxlib "github.com/cB-Sigma/knx"
)

type knxTestPeer struct {
	send func(context.Context, knxlib.LData) error
	lost chan struct{}
}

func (p *knxTestPeer) Send(ctx context.Context, frame knxlib.LData) error {
	return p.send(ctx, frame)
}

func (p *knxTestPeer) Lost() <-chan struct{} {
	return p.lost
}

func (*knxTestPeer) Err() error {
	return nil
}

func TestKNXConnectionReadFiltersResponses(t *testing.T) {
	address, err := knxlib.ParseGroupAddress("1/2/3")
	if err != nil {
		t.Fatal(err)
	}

	conn := &knxConnection{waiters: make(map[knxlib.GroupAddress]map[chan knxlib.LData]struct{})}
	conn.peer = &knxTestPeer{
		lost: make(chan struct{}),
		send: func(_ context.Context, frame knxlib.LData) error {
			if frame.APCI != knxlib.GroupValueRead || frame.Group() != address {
				t.Fatalf("unexpected read frame: %+v", frame)
			}
			conn.receive(knxlib.GroupFrame(knxlib.LDataInd, address, knxlib.GroupValueWrite, []byte{0}, true))
			conn.receive(knxlib.GroupFrame(knxlib.LDataInd, address, knxlib.GroupValueResponse, []byte{1}, true))
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	value, err := conn.read(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	if len(value) != 1 || value[0] != 1 {
		t.Fatalf("unexpected value: %v", value)
	}
	if len(conn.waiters) != 0 {
		t.Fatalf("read waiter was not removed: %v", conn.waiters)
	}
}

func TestKNXPluginWritesShortBoolean(t *testing.T) {
	address, err := knxlib.ParseGroupAddress("1/2/3")
	if err != nil {
		t.Fatal(err)
	}
	var sent knxlib.LData
	peer := &knxTestPeer{
		lost: make(chan struct{}),
		send: func(_ context.Context, frame knxlib.LData) error {
			sent = frame
			return nil
		},
	}
	dpt, err := knxlib.ParseDPT("1.001")
	if err != nil {
		t.Fatal(err)
	}
	p := &knxPlugin{
		conn:    &knxConnection{peer: peer, waiters: make(map[knxlib.GroupAddress]map[chan knxlib.LData]struct{})},
		address: address,
		dpt:     dpt,
		scale:   1,
	}

	if err := p.set(true); err != nil {
		t.Fatal(err)
	}
	if sent.APCI != knxlib.GroupValueWrite || sent.Group() != address || !sent.IsShort || sent.Short != 1 {
		t.Fatalf("unexpected write frame: %+v", sent)
	}
}

func TestKNXPluginDecodesScaledFloat(t *testing.T) {
	address, err := knxlib.ParseGroupAddress("1/2/3")
	if err != nil {
		t.Fatal(err)
	}
	dpt, err := knxlib.ParseDPT("5.010")
	if err != nil {
		t.Fatal(err)
	}
	data, err := dpt.Encode(float64(50))
	if err != nil {
		t.Fatal(err)
	}

	conn := &knxConnection{waiters: make(map[knxlib.GroupAddress]map[chan knxlib.LData]struct{})}
	conn.peer = &knxTestPeer{
		lost: make(chan struct{}),
		send: func(_ context.Context, frame knxlib.LData) error {
			conn.receive(knxlib.GroupFrame(knxlib.LDataInd, frame.Group(), knxlib.GroupValueResponse, data, dpt.Short()))
			return nil
		},
	}
	p := &knxPlugin{conn: conn, address: address, dpt: dpt, timeout: time.Second, scale: 0.1}

	value, err := p.value()
	if err != nil {
		t.Fatal(err)
	}
	if value != float64(5) {
		t.Fatalf("got %v, want 5", value)
	}
}

func TestKNXEndpoint(t *testing.T) {
	tests := []struct {
		name, address, host string
		port                int
		want                string
		wantErr             bool
	}{
		{name: "host", host: "192.0.2.10", port: 3671, want: "192.0.2.10:3671"},
		{name: "host with port", host: "knx.local", port: 1234, want: "knx.local:1234"},
		{name: "host includes port", host: "knx.local:1234", port: 3671, want: "knx.local:1234"},
		{name: "IPv6 host", host: "2001:db8::1", port: 3671, want: "[2001:db8::1]:3671"},
		{name: "address with port", address: "192.0.2.10:3672", port: 3671, want: "192.0.2.10:3672"},
		{name: "invalid endpoint port", address: "knx.local:invalid", port: 3671, wantErr: true},
		{name: "both configured", address: "192.0.2.10:3672", host: "knx.local", port: 3671, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := knxEndpoint(tt.address, tt.host, tt.port)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestKNXNumberRejectsInvalidValues(t *testing.T) {
	for _, value := range []any{map[string]any{"value": 1}, "not-a-number", math.Inf(1)} {
		if _, err := knxNumber(value); err == nil {
			t.Errorf("expected error for %v", value)
		}
	}
	if _, err := knxNumber(float64(1)); err != nil {
		t.Fatal(err)
	}
}
