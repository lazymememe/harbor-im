package im

import (
	"sync"
	"testing"
)

func TestHubWakesOnlyRegisteredUserSockets(t *testing.T) {
	h := NewHub(nil)
	newSocket := func(uid int64) *socket {
		return &socket{actor: Actor{UserID: uid}, wake: make(chan struct{}, 1)}
	}
	target, removed, other := newSocket(1), newSocket(1), newSocket(2)
	for _, c := range []*socket{target, removed, other} {
		if accepted, _ := h.register(c); !accepted {
			t.Fatal("connection rejected")
		}
	}
	h.unregister(removed)
	h.wakeUser(1)
	h.wakeUser(1)
	if len(target.wake) != 1 || len(removed.wake) != 0 || len(other.wake) != 0 {
		t.Fatal("wake must coalesce and only reach registered sockets of the target user")
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				c := newSocket(1)
				if accepted, _ := h.register(c); accepted {
					h.wakeUser(1)
					h.unregister(c)
				}
			}
		})
	}
	wg.Wait()

	for range 15 {
		if accepted, _ := h.register(newSocket(1)); !accepted {
			t.Fatal("expected a free connection slot")
		}
	}
	if accepted, _ := h.register(newSocket(1)); accepted {
		t.Fatal("accepted a seventeenth connection")
	}
}
