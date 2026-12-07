package admission

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrFull     = errors.New("request capacity is full")
	ErrDraining = errors.New("server is draining")
)

type Controller struct {
	mu        sync.Mutex
	active    int
	waiting   int
	maxActive int
	maxQueue  int
	draining  bool
	drainCh   chan struct{}
	idleCh    chan struct{}
	slots     chan struct{}
}

func New(maxActive, maxQueue int) (*Controller, error) {
	if maxActive < 1 || maxQueue < 0 {
		return nil, errors.New("max active must be positive and max queue cannot be negative")
	}
	idle := make(chan struct{})
	close(idle)
	return &Controller{
		maxActive: maxActive,
		maxQueue:  maxQueue,
		drainCh:   make(chan struct{}),
		idleCh:    idle,
		slots:     make(chan struct{}, maxActive),
	}, nil
}

func (c *Controller) Acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.draining {
		c.mu.Unlock()
		return nil, ErrDraining
	}
	select {
	case c.slots <- struct{}{}:
		release := c.activateLocked(ctx)
		c.mu.Unlock()
		if release == nil {
			<-c.slots
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, ErrDraining
		}
		return release, nil
	default:
	}
	if c.waiting >= c.maxQueue {
		c.mu.Unlock()
		return nil, ErrFull
	}
	c.waiting++
	drainCh := c.drainCh
	c.mu.Unlock()

	select {
	case c.slots <- struct{}{}:
		c.mu.Lock()
		c.waiting--
		release := c.activateLocked(ctx)
		c.mu.Unlock()
		if release == nil {
			<-c.slots
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, ErrDraining
		}
		return release, nil
	case <-ctx.Done():
		c.mu.Lock()
		c.waiting--
		c.mu.Unlock()
		return nil, ctx.Err()
	case <-drainCh:
		c.mu.Lock()
		c.waiting--
		c.mu.Unlock()
		return nil, ErrDraining
	}
}

func (c *Controller) activateLocked(ctx context.Context) func() {
	if c.draining || ctx.Err() != nil {
		return nil
	}
	if c.active == 0 {
		c.idleCh = make(chan struct{})
	}
	c.active++
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			c.active--
			if c.active == 0 {
				close(c.idleCh)
			}
			c.mu.Unlock()
			<-c.slots
		})
	}
}

func (c *Controller) Drain() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.draining {
		c.draining = true
		close(c.drainCh)
	}
}

func (c *Controller) WaitIdle(ctx context.Context) error {
	for {
		c.mu.Lock()
		if c.active == 0 {
			c.mu.Unlock()
			return nil
		}
		idleCh := c.idleCh
		c.mu.Unlock()
		select {
		case <-idleCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type Snapshot struct {
	Active    int  `json:"active"`
	Waiting   int  `json:"waiting"`
	MaxActive int  `json:"max_active"`
	MaxQueue  int  `json:"max_queue"`
	Draining  bool `json:"draining"`
}

func (c *Controller) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Snapshot{
		Active: c.active, Waiting: c.waiting, MaxActive: c.maxActive,
		MaxQueue: c.maxQueue, Draining: c.draining,
	}
}
