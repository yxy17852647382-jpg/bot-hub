package session

import (
	"context"
	"errors"
	"sync"
)

const MaxQueued = 5

var ErrQueueFull = errors.New("当前会话已有 5 条消息排队，本条未执行。可用 /queue 查看，或 /bg 另开会话。")

// 同一消息穿过多次等待时由收件入口决定能否回执。托管、定时任务不代发。
type waitKey struct{}
type WaitHook func(string) (func(), error)

func WithWait(ctx context.Context, onWait WaitHook) context.Context {
	return context.WithValue(ctx, waitKey{}, onWait)
}

func BeginWait(ctx context.Context, stage string) (func(), error) {
	done := Track(ctx, "wait")
	if h, _ := ctx.Value(waitKey{}).(WaitHook); h != nil {
		end, err := h(stage)
		if err != nil {
			done()
			return nil, err
		}
		return func() { end(); done() }, nil
	}
	return done, nil
}

// 主会话互斥在资源申请之前。等待同一会话不会占住其他会话的模型名额。
type Dispatcher struct {
	lanes   map[string]chan struct{}
	mu      sync.Mutex
	active  map[string]*serial
	waiting map[string]int
}
type serial struct {
	slot chan struct{}
	refs int
}

func NewDispatcher(read, write int) *Dispatcher {
	if read <= 0 {
		read = 4
	}
	if write <= 0 {
		write = 1
	}
	return &Dispatcher{lanes: map[string]chan struct{}{"main": make(chan struct{}, 4), "read": make(chan struct{}, read), "write": make(chan struct{}, write)}, active: map[string]*serial{}, waiting: make(map[string]int)}
}
func (d *Dispatcher) Snapshot() map[string]map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make(map[string]map[string]int)
	for key, slots := range d.lanes {
		out[key] = map[string]int{"used": len(slots), "capacity": cap(slots), "waiting": d.waiting[key]}
	}
	return out
}
func (d *Dispatcher) acquire(ctx context.Context, slots chan struct{}, stage string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	select {
	case slots <- struct{}{}:
		return nil
	default:
	}
	done, err := BeginWait(ctx, stage)
	if err != nil {
		return err
	}
	if stage == "session" {
		stage = "main"
	}
	d.mu.Lock()
	d.waiting[stage]++
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.waiting[stage]--
		d.mu.Unlock()
		done()
	}()
	select {
	case slots <- struct{}{}:
		if ctx.Err() != nil {
			<-slots
			return ctx.Err()
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (d *Dispatcher) Acquire(ctx context.Context, lane, conversation string) (func(), error) {
	slots := d.lanes[lane]
	if slots == nil {
		return nil, errors.New("未知执行通道")
	}
	var leave func()
	if lane == "main" && conversation != "" {
		d.mu.Lock()
		g := d.active[conversation]
		if g == nil {
			g = &serial{slot: make(chan struct{}, 1)}
			d.active[conversation] = g
		}
		g.refs++
		d.mu.Unlock()
		drop := func() {
			d.mu.Lock()
			g.refs--
			if g.refs == 0 {
				delete(d.active, conversation)
			}
			d.mu.Unlock()
		}
		if err := d.acquire(ctx, g.slot, "session"); err != nil {
			drop()
			return nil, err
		}
		leave = func() { <-g.slot; drop() }
	}
	if err := d.acquire(ctx, slots, lane); err != nil {
		if leave != nil {
			leave()
		}
		return nil, err
	}
	return func() {
		<-slots
		if leave != nil {
			leave()
		}
	}, nil
}
