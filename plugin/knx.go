package plugin

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	knxlib "github.com/cB-Sigma/knx"
	"github.com/evcc-io/evcc/util"
)

type knxPeer interface {
	Send(context.Context, knxlib.LData) error
	Lost() <-chan struct{}
	Err() error
}

type knxConnection struct {
	peer    knxPeer
	mu      sync.Mutex
	waiters map[knxlib.GroupAddress]map[chan knxlib.LData]struct{}
}

type knxPlugin struct {
	conn    *knxConnection
	address knxlib.GroupAddress
	dpt     knxlib.DPT
	timeout time.Duration
	scale   float64
}

type knxConnectionConfig struct {
	Mode      string
	Address   string
	Host      string
	Port      int
	Multicast string
	Interface string
}

var knxConnections = struct {
	sync.Mutex
	values map[string]*knxConnection
}{values: make(map[string]*knxConnection)}

func init() {
	registry.AddCtx("knx", NewKNXFromConfig)
}

// NewKNXFromConfig creates a KNXnet/IP plugin for a group address.
func NewKNXFromConfig(ctx context.Context, other map[string]any) (Plugin, error) {
	cc := struct {
		knxConnectionConfig `mapstructure:",squash"`
		Group               string
		DPT                 string
		Timeout             time.Duration
		Scale               float64
	}{
		knxConnectionConfig: knxConnectionConfig{Mode: "tunnel", Port: knxlib.DefaultPort},
		Timeout:             5 * time.Second,
		Scale:               1,
	}

	if err := util.DecodeOther(other, &cc); err != nil {
		return nil, err
	}
	if cc.Group == "" {
		return nil, errors.New("missing group address")
	}
	address, err := knxlib.ParseGroupAddress(cc.Group)
	if err != nil {
		return nil, err
	}
	if cc.DPT == "" {
		return nil, errors.New("missing KNX datapoint type")
	}
	dpt, err := knxlib.ParseDPT(cc.DPT)
	if err != nil {
		return nil, err
	}
	if cc.Timeout <= 0 {
		return nil, errors.New("timeout must be positive")
	}
	if math.IsNaN(cc.Scale) || math.IsInf(cc.Scale, 0) || cc.Scale == 0 {
		return nil, errors.New("scale must be a finite, non-zero value")
	}

	conn, err := getKNXConnection(ctx, cc.knxConnectionConfig)
	if err != nil {
		return nil, err
	}

	return &knxPlugin{
		conn:    conn,
		address: address,
		dpt:     dpt,
		timeout: cc.Timeout,
		scale:   cc.Scale,
	}, nil
}

func getKNXConnection(ctx context.Context, cc knxConnectionConfig) (*knxConnection, error) {
	mode := strings.ToLower(cc.Mode)
	if mode == "" {
		mode = "tunnel"
	}
	if cc.Port == 0 {
		cc.Port = knxlib.DefaultPort
	}
	if cc.Port < 1 || cc.Port > 65535 {
		return nil, fmt.Errorf("invalid KNX/IP port: %d", cc.Port)
	}
	if cc.Multicast == "" {
		cc.Multicast = knxlib.DefaultMulticast
	}

	var endpoint string
	if mode == "tunnel" {
		var err error
		endpoint, err = knxEndpoint(cc.Address, cc.Host, cc.Port)
		if err != nil {
			return nil, err
		}
	} else if mode != "routing" {
		return nil, fmt.Errorf("invalid KNX/IP mode %q: expected tunnel or routing", cc.Mode)
	}

	key := fmt.Sprintf("%s|%s", mode, endpoint)
	if mode == "routing" {
		key = fmt.Sprintf("%s|%s|%s", key, cc.Multicast, cc.Interface)
	}
	knxConnections.Lock()
	defer knxConnections.Unlock()

	if conn := knxConnections.values[key]; conn != nil {
		select {
		case <-conn.peer.Lost():
			delete(knxConnections.values, key)
		default:
			return conn, nil
		}
	}

	log := util.ContextLoggerWithDefault(ctx, util.NewLogger("knx"))
	conn := &knxConnection{waiters: make(map[knxlib.GroupAddress]map[chan knxlib.LData]struct{})}
	onError := func(err error) {
		log.WARN.Printf("KNX/IP: %v", err)
	}

	switch mode {
	case "tunnel":
		peer, err := knxlib.DialTunnel(ctx, endpoint, knxlib.TunnelOptions{
			OnFrame: conn.receive,
			OnError: onError,
		})
		if err != nil {
			return nil, fmt.Errorf("KNX/IP tunnel: %w", err)
		}
		conn.peer = peer
	case "routing":
		router, err := knxlib.ListenRouting(knxlib.RoutingOptions{
			Group:     cc.Multicast,
			Interface: cc.Interface,
			OnFrame:   conn.receive,
			OnError:   onError,
		})
		if err != nil {
			return nil, fmt.Errorf("KNX/IP routing: %w", err)
		}
		conn.peer = router
	}

	knxConnections.values[key] = conn
	return conn, nil
}

func knxEndpoint(address, host string, port int) (string, error) {
	if address != "" && host != "" {
		return "", errors.New("configure either address or host, not both")
	}
	if address == "" {
		address = host
	}
	if address == "" {
		return "", errors.New("missing KNX/IP host for tunnel mode")
	}
	if _, endpointPort, err := net.SplitHostPort(address); err == nil {
		endpointPortNumber, err := strconv.Atoi(endpointPort)
		if err != nil || endpointPortNumber < 1 || endpointPortNumber > 65535 {
			return "", fmt.Errorf("invalid KNX/IP endpoint port %q", endpointPort)
		}
		return address, nil
	}
	hostName := strings.Trim(address, "[]")
	if ip := net.ParseIP(hostName); ip != nil {
		return net.JoinHostPort(ip.String(), strconv.Itoa(port)), nil
	}
	if strings.Contains(address, ":") {
		return "", fmt.Errorf("invalid KNX/IP address %q: IPv6 addresses with a port must be bracketed", address)
	}
	return net.JoinHostPort(hostName, strconv.Itoa(port)), nil
}

func (c *knxConnection) receive(frame knxlib.LData) {
	if frame.Code != knxlib.LDataInd || !frame.GroupTarget || frame.APCI != knxlib.GroupValueResponse {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for waiter := range c.waiters[frame.Group()] {
		select {
		case waiter <- frame:
		default:
		}
	}
}

func (c *knxConnection) read(ctx context.Context, address knxlib.GroupAddress) ([]byte, error) {
	waiter := make(chan knxlib.LData, 1)
	c.mu.Lock()
	if c.waiters[address] == nil {
		c.waiters[address] = make(map[chan knxlib.LData]struct{})
	}
	c.waiters[address][waiter] = struct{}{}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiters[address], waiter)
		if len(c.waiters[address]) == 0 {
			delete(c.waiters, address)
		}
		c.mu.Unlock()
	}()

	if err := c.peer.Send(ctx, knxlib.GroupFrame(knxlib.LDataReq, address, knxlib.GroupValueRead, nil, false)); err != nil {
		return nil, fmt.Errorf("sending group read to %s: %w", address, err)
	}

	select {
	case frame := <-waiter:
		return frame.Value(), nil
	case <-ctx.Done():
		return nil, fmt.Errorf("waiting for group response from %s: %w", address, ctx.Err())
	case <-c.peer.Lost():
		if err := c.peer.Err(); err != nil {
			return nil, fmt.Errorf("KNX/IP connection lost: %w", err)
		}
		return nil, errors.New("KNX/IP connection lost")
	}
}

func (p *knxPlugin) value() (any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	defer cancel()

	data, err := p.conn.read(ctx, p.address)
	if err != nil {
		return nil, err
	}
	value, err := p.dpt.Decode(data)
	if err != nil {
		return nil, fmt.Errorf("decoding KNX group %s as DPT %s: %w", p.address, p.dpt, err)
	}
	switch v := value.(type) {
	case float64:
		value = v * p.scale
	}
	return value, nil
}

func (p *knxPlugin) set(value any) error {
	if v, ok := value.(float64); ok {
		value = v * p.scale
	}
	data, err := p.dpt.Encode(value)
	if err != nil {
		return fmt.Errorf("encoding KNX group %s as DPT %s: %w", p.address, p.dpt, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	defer cancel()
	frame := knxlib.GroupFrame(knxlib.LDataReq, p.address, knxlib.GroupValueWrite, data, p.dpt.Short())
	if err := p.conn.peer.Send(ctx, frame); err != nil {
		return fmt.Errorf("writing KNX group %s: %w", p.address, err)
	}
	return nil
}

var _ FloatGetter = (*knxPlugin)(nil)

func (p *knxPlugin) FloatGetter() (func() (float64, error), error) {
	return func() (float64, error) {
		value, err := p.value()
		if err != nil {
			return 0, err
		}
		return knxNumber(value)
	}, nil
}

var _ IntGetter = (*knxPlugin)(nil)

func (p *knxPlugin) IntGetter() (func() (int64, error), error) {
	return func() (int64, error) {
		value, err := p.value()
		if err != nil {
			return 0, err
		}
		number, err := knxNumber(value)
		if err != nil {
			return 0, err
		}
		if number < math.MinInt64 || number >= math.MaxInt64 {
			return 0, fmt.Errorf("KNX value %v is outside int64 range", number)
		}
		return int64(math.Round(number)), nil
	}, nil
}

var _ BoolGetter = (*knxPlugin)(nil)

func (p *knxPlugin) BoolGetter() (func() (bool, error), error) {
	return func() (bool, error) {
		value, err := p.value()
		if err != nil {
			return false, err
		}
		switch v := value.(type) {
		case bool:
			return v, nil
		case float64:
			return v != 0, nil
		default:
			return false, fmt.Errorf("KNX group %s returned %T, not a boolean or number", p.address, value)
		}
	}, nil
}

var _ StringGetter = (*knxPlugin)(nil)

func (p *knxPlugin) StringGetter() (func() (string, error), error) {
	return func() (string, error) {
		value, err := p.value()
		if err != nil {
			return "", err
		}
		return fmt.Sprint(value), nil
	}, nil
}

var _ FloatSetter = (*knxPlugin)(nil)

func (p *knxPlugin) FloatSetter(_ string) (func(float64) error, error) {
	return func(value float64) error {
		return p.set(value)
	}, nil
}

var _ IntSetter = (*knxPlugin)(nil)

func (p *knxPlugin) IntSetter(_ string) (func(int64) error, error) {
	return func(value int64) error {
		return p.set(float64(value))
	}, nil
}

var _ BoolSetter = (*knxPlugin)(nil)

func (p *knxPlugin) BoolSetter(_ string) (func(bool) error, error) {
	return func(value bool) error {
		return p.set(value)
	}, nil
}

var _ StringSetter = (*knxPlugin)(nil)

func (p *knxPlugin) StringSetter(_ string) (func(string) error, error) {
	return func(value string) error {
		return p.set(value)
	}, nil
}

func knxNumber(value any) (float64, error) {
	switch v := value.(type) {
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, fmt.Errorf("invalid KNX numeric value: %v", v)
		}
		return v, nil
	case string:
		number, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, fmt.Errorf("KNX value %q is not numeric: %w", v, err)
		}
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return 0, fmt.Errorf("invalid KNX numeric value: %v", number)
		}
		return number, nil
	default:
		return 0, fmt.Errorf("KNX value has unsupported numeric type %T", value)
	}
}
