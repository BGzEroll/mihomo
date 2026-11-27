package dns

import (
	"container/heap"
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/resolver"

	D "github.com/miekg/dns"
)

const (
	prefetchConcurrency = 64
	prefetchRetryDelay  = 30 * time.Second
	prefetchBusyDelay   = time.Second
)

type prefetchContextKey struct{}

type prefetchTask struct {
	key   string
	entry *cacheEntry
	when  time.Time
	index int // -1 while running
}

type prefetchHeap []*prefetchTask

func (h prefetchHeap) Len() int           { return len(h) }
func (h prefetchHeap) Less(i, j int) bool { return h[i].when.Before(h[j].when) }
func (h prefetchHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *prefetchHeap) Push(x any) {
	task := x.(*prefetchTask)
	task.index = len(*h)
	*h = append(*h, task)
}

func (h *prefetchHeap) Pop() any {
	last := len(*h) - 1
	task := (*h)[last]
	task.index = -1
	(*h)[last] = nil
	*h = (*h)[:last]
	return task
}

// The resolver's cacheMu protects both the heap and the latest entry of each
// running task. Cache eviction callbacks run with cacheMu already held.
type prefetchScheduler struct {
	queue  prefetchHeap
	tasks  map[string]*prefetchTask
	active int
	wake   chan struct{}
}

func (s *prefetchScheduler) next() time.Time {
	if len(s.queue) != 0 {
		return s.queue[0].when
	}
	return time.Time{}
}

func (s *prefetchScheduler) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *prefetchScheduler) set(key string, entry *cacheEntry) {
	if entry != nil && entry.query == nil {
		entry = nil
	}

	task := s.tasks[key]
	if task != nil && task.index < 0 {
		// Give the running task's slot to the latest resident entry when it finishes.
		task.entry = entry
		return
	}
	previous := s.next()
	switch {
	case entry == nil:
		if task != nil {
			heap.Remove(&s.queue, task.index)
			delete(s.tasks, key)
		}
	case task != nil:
		task.entry, task.when = entry, entry.nextRefresh
		heap.Fix(&s.queue, task.index)
	default:
		task = &prefetchTask{key: key, entry: entry, when: entry.nextRefresh}
		s.tasks[key] = task
		heap.Push(&s.queue, task)
	}
	if previous != s.next() {
		s.notify()
	}
}

func (s *prefetchScheduler) clear() {
	for key, task := range s.tasks {
		if task.index < 0 {
			task.entry = nil
		} else {
			delete(s.tasks, key)
		}
	}
	s.queue = nil
	s.notify()
}

// schedulePrefetch is called with cacheMu held, in the same order as cache mutations.
func (r *Resolver) schedulePrefetch(key string, entry *cacheEntry) {
	if r.prefetcher != nil {
		r.prefetcher.set(key, entry)
	}
}

func (r *Resolver) evictPrefetch(key string, _ *cacheEntry) {
	r.schedulePrefetch(key, nil)
}

func (r *Resolver) initPrefetch() *prefetchScheduler {
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	s := &prefetchScheduler{
		tasks: make(map[string]*prefetchTask),
		wake:  make(chan struct{}, 1),
	}
	r.prefetcher = s
	// The system resolver can retain cached answers while prefetch is disabled.
	r.cache.Range(s.set)
	return s
}

func startPrefetch(resolvers ...*Resolver) func() {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, r := range resolvers {
		if r == nil {
			continue
		}
		s := r.initPrefetch()
		wg.Add(1)
		go func(r *Resolver) {
			defer wg.Done()
			s.run(ctx, r)
		}(r)
	}
	return func() {
		cancel()
		wg.Wait()
	}
}

func (rs Resolvers) StopPrefetch() {
	if rs.stopPrefetch != nil {
		rs.stopPrefetch()
	}
}

func (s *prefetchScheduler) run(ctx context.Context, r *Resolver) {
	var timer *time.Timer
	var workers sync.WaitGroup
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		r.cacheMu.Lock()
		r.prefetcher = nil
		r.cacheMu.Unlock()
		workers.Wait()
	}()

	for ctx.Err() == nil {
		var next time.Time
		r.cacheMu.Lock()
		for s.active < prefetchConcurrency && len(s.queue) != 0 {
			task := s.queue[0]
			if time.Until(task.when) > 0 {
				next = task.when
				break
			}
			heap.Pop(&s.queue)
			s.active++
			workers.Add(1)
			go func(task *prefetchTask, entry *cacheEntry) {
				defer workers.Done()
				r.prefetch(ctx, task.key, entry)
				s.complete(ctx, r, task, entry)
			}(task, task.entry)
		}
		r.cacheMu.Unlock()

		// With no slot available, completion signals wake instead of arming a timer.
		var timerC <-chan time.Time
		if !next.IsZero() {
			if timer == nil {
				timer = time.NewTimer(time.Until(next))
			} else {
				timer.Reset(time.Until(next))
			}
			timerC = timer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-timerC:
		case <-s.wake:
			// The timer has only one reader. Drain an expired, unread tick before Reset.
			if timerC != nil && !timer.Stop() {
				<-timerC
			}
		}
	}
}

func (s *prefetchScheduler) complete(ctx context.Context, r *Resolver, task *prefetchTask, attempted *cacheEntry) {
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	s.active--
	if ctx.Err() != nil {
		return
	}
	if task.entry == nil {
		delete(s.tasks, task.key)
	} else {
		task.when = task.entry.nextRefresh
		if task.entry == attempted {
			// A foreground Singleflight was already running for this key.
			task.when = time.Now().Add(prefetchBusyDelay)
		}
		heap.Push(&s.queue, task)
	}
	s.notify()
}

func (r *Resolver) prefetch(ctx context.Context, key string, old *cacheEntry) {
	current, expire, _ := r.cache.PeekWithExpire(key)
	if current != old || ctx.Err() != nil {
		return
	}

	r.group.DoIfIdle(key, func() (*exchangeResult, error) {
		query := old.query.Copy()
		query.Id = D.Id()
		background := context.WithValue(ctx, prefetchContextKey{}, struct{}{})
		queryCtx, cancel := context.WithTimeout(background, resolver.DefaultDNSTimeout)
		defer cancel()
		msg, cacheable, err := r.exchangeUpstream(queryCtx, query)
		result := &exchangeResult{msg: msg}
		if err == nil {
			result.prepareCache(old.query.Question[0], old.query, cacheable)
		}

		r.cacheMu.Lock()
		defer r.cacheMu.Unlock()
		if ctx.Err() != nil {
			result.entry = nil
			return result, err
		}

		entry, nextExpire := result.entry, result.expire
		if !cacheable || entry == nil {
			retry := *old
			retry.nextRefresh = time.Now().Add(prefetchRetryDelay)
			entry, nextExpire = &retry, expire
		}
		if r.cache.ReplaceIf(key, func(current *cacheEntry) bool { return current == old }, entry, nextExpire) {
			r.schedulePrefetch(key, entry)
		}
		return result, err
	})
}
