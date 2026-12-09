package idle

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type State int32

const (
	Active State = iota

	Draining

	Idle

	DeepIdle
)

func (s State) String() string {
	switch s {
	case Active:
		return "active"
	case Draining:
		return "draining"
	case Idle:
		return "idle"
	case DeepIdle:
		return "deep_idle"
	default:
		return "unknown"
	}
}

const (
	DefaultIdleAfter = 20 * time.Second

	DefaultDrainFor = 2 * time.Second

	DefaultDeepIdleAfter = 5 * time.Minute

	DefaultByteFloor = 1024

	DefaultSampleEvery = time.Second
)

type Sample struct {
	Sent          int64
	Recv          int64
	ActiveStreams int
	QueuedBytes   int64
	Downloading   bool
}

type Options struct {
	IdleAfter     time.Duration
	DrainFor      time.Duration
	DeepIdleAfter time.Duration
	ByteFloor     int64
	SampleEvery   time.Duration
	Now           func() time.Time
}

func (o Options) withDefaults() Options {
	if o.IdleAfter <= 0 {
		o.IdleAfter = DefaultIdleAfter
	}
	if o.DrainFor < 0 {
		o.DrainFor = 0
	}
	if o.DrainFor == 0 {
		o.DrainFor = DefaultDrainFor
	}
	if o.DeepIdleAfter <= 0 {
		o.DeepIdleAfter = DefaultDeepIdleAfter
	}
	if o.ByteFloor <= 0 {
		o.ByteFloor = DefaultByteFloor
	}
	if o.SampleEvery <= 0 {
		o.SampleEvery = DefaultSampleEvery
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

type Snapshot struct {
	State         State         `json:"state"`
	ScreenOff     bool          `json:"screen_off"`
	Downloading   bool          `json:"downloading"`
	ActiveStreams int           `json:"active_streams"`
	QueuedBytes   int64         `json:"queued_bytes"`
	QuietFor      time.Duration `json:"quiet_for"`
}

type Controller struct {
	opts Options
	now  func() time.Time

	mu sync.Mutex

	state State

	stateAtomic atomic.Int32

	lastUseful   time.Time
	lastUsefulNs atomic.Int64
	pending      int64
	pendingBytes atomic.Int64

	screenOff     bool
	downloading   bool
	activeStreams int
	queuedBytes   int64

	wake chan struct{}

	changes chan struct{}

	subs   map[uint64]func(State)
	nextID uint64
}

func New() *Controller { return NewWithOptions(Options{}) }

func NewWithOptions(o Options) *Controller {
	o = o.withDefaults()
	c := &Controller{
		opts:    o,
		now:     o.Now,
		state:   Active,
		wake:    make(chan struct{}),
		changes: make(chan struct{}),
		subs:    make(map[uint64]func(State)),
	}
	c.lastUseful = c.now()
	c.lastUsefulNs.Store(c.lastUseful.UnixNano())
	c.stateAtomic.Store(int32(Active))
	return c
}

var (
	globalOnce      sync.Once
	globalDefault   *Controller
	globalInstalled atomic.Pointer[Controller]
)

func defaultController() *Controller {
	globalOnce.Do(func() {
		globalDefault = New()
	})
	return globalDefault
}

func Install(c *Controller) {
	if c == nil {
		globalInstalled.Store(nil)
		return
	}
	globalInstalled.Store(c)
}

func Uninstall(c *Controller) {
	if c == nil {
		return
	}
	globalInstalled.CompareAndSwap(c, nil)
}

func Current() *Controller {
	if c := globalInstalled.Load(); c != nil {
		return c
	}
	return defaultController()
}

func CurrentState() State { return Current().State() }

func (c *Controller) State() State {
	if c == nil {
		return Active
	}
	return State(c.stateAtomic.Load())
}

func (c *Controller) Active() bool { return c.State() == Active }

func (c *Controller) Idle() bool { return c.State() >= Idle }

func (c *Controller) DeepIdle() bool { return c.State() == DeepIdle }

func (c *Controller) Poke() {
	if c == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	subs := c.pokeLocked(now)
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) pokeLocked(now time.Time) []func(State) {
	c.setLastUsefulLocked(now)
	c.pending = 0
	c.pendingBytes.Store(0)
	c.wakeLocked()
	if c.state != Active {
		return c.setStateLocked(Active)
	}
	return nil
}

func (c *Controller) Observe(sent, recv int64) {
	if c == nil {
		return
	}
	if sent < 0 {
		sent = 0
	}
	if recv < 0 {
		recv = 0
	}
	total := sent + recv
	if total == 0 {
		return
	}

	if c.stateAtomic.Load() == int32(Active) {
		now := c.now()
		pending := c.pendingBytes.Add(total)
		if pending >= c.opts.ByteFloor {
			c.pendingBytes.Store(0)
			c.lastUsefulNs.Store(now.UnixNano())
			return
		}

		return
	}

	now := c.now()
	c.mu.Lock()
	c.pending += total
	c.pendingBytes.Store(c.pending)
	substantial := c.pending >= c.opts.ByteFloor
	if substantial {
		c.pending = 0
		c.pendingBytes.Store(0)
		c.setLastUsefulLocked(now)
	}

	var subs []func(State)
	if c.state != Active {
		subs = c.setStateLocked(Active)
	}
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) setLastUsefulLocked(t time.Time) {
	c.lastUseful = t
	c.lastUsefulNs.Store(t.UnixNano())
}

func (c *Controller) ObserveInteractive(sent, recv int64) {
	if c == nil {
		return
	}
	if sent < 0 {
		sent = 0
	}
	if recv < 0 {
		recv = 0
	}
	if sent+recv == 0 {
		return
	}
	if c.stateAtomic.Load() == int32(Active) {
		c.lastUsefulNs.Store(c.now().UnixNano())
		return
	}
	c.mu.Lock()
	c.setLastUsefulLocked(c.now())
	c.pending = 0
	c.pendingBytes.Store(0)
	var subs []func(State)
	if c.state != Active {
		subs = c.setStateLocked(Active)
	}
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) Apply(s Sample) {
	if c == nil {
		return
	}
	c.SetDownloading(s.Downloading)
	c.SetActiveStreams(s.ActiveStreams)
	c.SetQueuedBytes(s.QueuedBytes)
	c.Observe(s.Sent, s.Recv)
}

func (c *Controller) SetScreenOff(off bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	var subs []func(State)
	if c.screenOff != off {
		c.screenOff = off
		subs = c.refreshLocked()
	}
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) ScreenOff() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.screenOff
}

func (c *Controller) SetDownloading(d bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	var subs []func(State)
	if c.downloading != d {
		c.downloading = d
		subs = c.refreshLocked()
	}
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) Downloading() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.downloading
}

func (c *Controller) SetActiveStreams(n int) {
	if c == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	c.mu.Lock()
	var subs []func(State)
	if c.activeStreams != n {
		c.activeStreams = n
		subs = c.refreshLocked()
	}
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) SetQueuedBytes(n int64) {
	if c == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	c.mu.Lock()
	var subs []func(State)
	if c.queuedBytes != n {
		c.queuedBytes = n
		subs = c.refreshLocked()
	}
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) Tick() {
	if c == nil {
		return
	}
	c.mu.Lock()
	subs := c.refreshLocked()
	c.mu.Unlock()
	c.notify(subs)
}

func (c *Controller) Run(ctx context.Context, every time.Duration, sample func() Sample) {
	if c == nil {
		return
	}
	if every <= 0 {
		every = c.opts.SampleEvery
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if sample != nil {
				c.Apply(sample())
			} else {
				c.Tick()
			}
		}
	}
}

func (c *Controller) Changes() <-chan struct{} {
	if c == nil {
		ch := make(chan struct{})
		return ch
	}
	c.mu.Lock()
	ch := c.changes
	c.mu.Unlock()
	return ch
}

func (c *Controller) Wake() <-chan struct{} {
	if c == nil {
		ch := make(chan struct{})
		return ch
	}
	c.mu.Lock()
	ch := c.wake
	c.mu.Unlock()
	return ch
}

func (c *Controller) WaitActive(ctx context.Context) error {
	if c == nil || c.Active() {
		return nil
	}
	for {
		ch := c.Wake()
		if c.Active() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *Controller) Subscribe(fn func(State)) func() {
	if c == nil || fn == nil {
		return func() {}
	}
	c.mu.Lock()
	id := c.nextID
	c.nextID++
	c.subs[id] = fn
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		delete(c.subs, id)
		c.mu.Unlock()
	}
}

func (c *Controller) Snapshot() Snapshot {
	if c == nil {
		return Snapshot{State: Active}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return Snapshot{
		State:         c.state,
		ScreenOff:     c.screenOff,
		Downloading:   c.downloading,
		ActiveStreams: c.activeStreams,
		QueuedBytes:   c.queuedBytes,
		QuietFor:      c.now().Sub(c.lastUseful),
	}
}

func (c *Controller) QuietFor() time.Duration {
	if c == nil {
		return 0
	}
	return c.now().Sub(c.lastUsefulTime())
}

func (c *Controller) lastUsefulTime() time.Time {
	if ns := c.lastUsefulNs.Load(); ns != 0 {
		return time.Unix(0, ns)
	}
	return c.lastUseful
}

func (c *Controller) refreshLocked() []func(State) {
	return c.applyLocked(c.now())
}

func (c *Controller) applyLocked(now time.Time) []func(State) {

	c.pending = 0
	c.pendingBytes.Store(0)

	busy := c.downloading || c.activeStreams > 0 || c.queuedBytes > 0
	if busy {

		c.setLastUsefulLocked(now)
		return c.setStateLocked(Active)
	}

	var next State
	switch {
	case c.screenOff:
		next = DeepIdle
	default:
		quiet := now.Sub(c.lastUsefulTime())
		switch {
		case quiet >= c.opts.DeepIdleAfter:
			next = DeepIdle
		case quiet >= c.opts.IdleAfter+c.opts.DrainFor:
			next = Idle
		case quiet >= c.opts.IdleAfter:
			next = Draining
		default:
			next = Active
		}
	}
	return c.setStateLocked(next)
}

func (c *Controller) setStateLocked(next State) []func(State) {
	if c.state == next {
		return nil
	}
	c.state = next
	c.stateAtomic.Store(int32(next))

	close(c.changes)
	c.changes = make(chan struct{})

	if next == Active {
		c.wakeLocked()
	}

	if len(c.subs) == 0 {
		return nil
	}
	subs := make([]func(State), 0, len(c.subs))
	for _, fn := range c.subs {
		subs = append(subs, fn)
	}
	return subs
}

func (c *Controller) notify(subs []func(State)) {
	if len(subs) == 0 {
		return
	}
	state := c.State()
	for _, fn := range subs {
		fn(state)
	}
}

func (c *Controller) wakeLocked() {
	close(c.wake)
	c.wake = make(chan struct{})
}

func Interval(active, idle, deep time.Duration) time.Duration {
	switch CurrentState() {
	case Idle:
		return idle
	case DeepIdle:
		return deep
	default:
		return active
	}
}

func Poke() { Current().Poke() }

func Observe(sent, recv int64) { Current().Observe(sent, recv) }

func ObserveInteractive(sent, recv int64) { Current().ObserveInteractive(sent, recv) }
