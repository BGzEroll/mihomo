package dns

import (
	"container/heap"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestPrefetchHeapOrder(t *testing.T) {
	r := NewResolverFromClient(nil)
	s := r.initPrefetch()
	now := time.Now()
	for _, delay := range []time.Duration{3, 1, 2, 1} {
		seedPrefetchAt(t, r, prefetchQuestion(fmt.Sprintf("%d-%d.test.", delay, len(s.queue))), 300, now.Add(delay*time.Second))
	}
	for _, delay := range []time.Duration{1, 1, 2, 3} {
		require.Equal(t, now.Add(delay*time.Second), s.next())
		heap.Pop(&s.queue)
	}
	require.True(t, s.next().IsZero())
}

func TestPrefetchTimerRearmsForEarlierTask(t *testing.T) {
	calls := make(chan string, 2)
	r := NewResolverFromClient(prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
		calls <- query.Question[0].Name
		return prefetchReply(query, 300, 2), nil
	}))
	late := prefetchQuestion("late.test.")
	seedPrefetchAt(t, r, late, 300, time.Now().Add(time.Hour))
	stop := startPrefetch(r)
	t.Cleanup(stop)

	early := prefetchQuestion("early.test.")
	seedPrefetchAt(t, r, early, 300, time.Now().Add(20*time.Millisecond))
	require.Equal(t, "early.test.", waitPrefetch(t, calls))

	seedPrefetchAt(t, r, late, 300, time.Now().Add(20*time.Millisecond))
	require.Equal(t, "late.test.", waitPrefetch(t, calls))
}

func TestPrefetchQueueTracksResidentEntries(t *testing.T) {
	for _, algorithm := range []string{"lru", "arc"} {
		t.Run(algorithm, func(t *testing.T) {
			const capacity = 32
			r := NewResolverFromClient(nil)
			r.cache = r.newCache(Config{CacheAlgorithm: algorithm, CacheMaxSize: capacity})
			stop := startPrefetch(r)
			t.Cleanup(stop)
			when := time.Now().Add(time.Hour)
			var writers sync.WaitGroup
			for writer := 0; writer < 4; writer++ {
				writers.Add(1)
				go func(writer int) {
					defer writers.Done()
					for i := 0; i < 256; i++ {
						q := prefetchQuestion(fmt.Sprintf("%d-%d.test.", writer, i))
						seedPrefetchAt(t, r, q, 7200, when)
						seedPrefetchAt(t, r, q, 7200, when.Add(time.Duration(i)*time.Second))
					}
				}(writer)
			}
			writers.Wait()

			func() {
				r.cacheMu.Lock()
				defer r.cacheMu.Unlock()
				s := r.prefetcher
				count := 0
				r.cache.Range(func(key string, entry *cacheEntry) {
					count++
					task := s.tasks[key]
					require.NotNil(t, task, key)
					require.Same(t, entry, task.entry)
					require.Same(t, task, s.queue[task.index])
					require.Equal(t, entry.nextRefresh, task.when)
				})
				require.Equal(t, capacity, count)
				require.Len(t, s.queue, count)
				require.Len(t, s.tasks, count)

				// An entry replaced by an ineligible response leaves the heap.
				key := s.queue[0].key
				entry, expire, _ := r.cache.PeekWithExpire(key)
				ineligible := *entry
				ineligible.query = nil
				r.setCacheEntry(key, &ineligible, expire)
				require.NotContains(t, s.tasks, key)
				require.Len(t, s.queue, count-1)
			}()
			r.ClearCache()
			r.cacheMu.Lock()
			pending, tracked := len(r.prefetcher.queue), len(r.prefetcher.tasks)
			r.cacheMu.Unlock()
			require.Zero(t, pending)
			require.Zero(t, tracked)
		})
	}
}

func TestPrefetchARCTracksEvictionOnGhostHit(t *testing.T) {
	r := NewResolverFromClient(nil)
	r.cache = r.newCache(Config{CacheAlgorithm: "arc", CacheMaxSize: 2})
	s := r.initPrefetch()
	a := prefetchQuestion("ghost.test.")
	b := prefetchQuestion("frequent.test.")
	aKey, bKey := a.Question[0].String(), b.Question[0].String()
	seedPrefetch(t, r, a, 300)
	seedPrefetch(t, r, b, 300)
	r.cacheMu.Lock()
	r.cache.GetWithExpire(bKey)
	r.cacheMu.Unlock()
	seedPrefetch(t, r, prefetchQuestion("recent.test."), 300)
	require.NotContains(t, s.tasks, aKey)

	r.cacheMu.Lock()
	_, _, hit := r.cache.GetWithExpire(aKey)
	r.cacheMu.Unlock()
	require.False(t, hit)
	require.NotContains(t, s.tasks, aKey)
	require.NotContains(t, s.tasks, bKey)
	require.Len(t, s.queue, 1)
}

func TestPrefetchRunningTaskAcrossClear(t *testing.T) {
	calls := make(chan int32, 2)
	release := make(chan struct{})
	var count int32
	r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
		count++
		n := count
		calls <- n
		if n == 1 {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return prefetchReply(query, 300, byte(n+1)), nil
	}))
	q := prefetchQuestion("clear-running.test.")
	key := q.Question[0].String()
	seedPrefetchAt(t, r, q, 300, time.Now())
	seedPrefetch(t, r, prefetchQuestion("pending.test."), 300)
	stop := startPrefetch(r)
	t.Cleanup(stop)
	require.EqualValues(t, 1, waitPrefetch(t, calls))

	r.ClearCache()
	r.cacheMu.Lock()
	s := r.prefetcher
	pending, tracked, resident := len(s.queue), len(s.tasks), s.tasks[key].entry
	r.cacheMu.Unlock()
	require.Zero(t, pending)
	require.Equal(t, 1, tracked)
	require.Nil(t, resident)

	// A client establishes a new generation while the old query is still running.
	newer := seedPrefetchAt(t, r, q, 300, time.Now())
	r.cacheMu.Lock()
	pending, running, resident := len(s.queue), s.active, s.tasks[key].entry
	r.cacheMu.Unlock()
	require.Zero(t, pending)
	require.Equal(t, 1, running)
	require.Same(t, newer, resident)
	close(release)
	require.EqualValues(t, 2, waitPrefetch(t, calls))
	require.Eventually(t, func() bool {
		entry, _, ok := r.cache.PeekWithExpire(key)
		return ok && entry.msg.Answer[0].(*D.A).A.To4()[3] == 3
	}, time.Second, time.Millisecond)
}

func TestSystemPrefetchRestartsWithRetainedCache(t *testing.T) {
	original := systemResolver
	t.Cleanup(func() { systemResolver = original })
	calls := make(chan string, 1)
	r := NewResolverFromClient(prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
		calls <- query.Question[0].Name
		return prefetchReply(query, 300, 2), nil
	}))
	systemResolver = r
	retained := prefetchQuestion("retained.test.")
	key := retained.Question[0].String()
	entry := seedPrefetchAt(t, r, retained, 7200, time.Now().Add(time.Hour))
	stop := StartSystemPrefetch()
	stop()
	require.Nil(t, r.prefetcher)
	current, _, ok := r.cache.PeekWithExpire(key)
	require.True(t, ok)
	require.Same(t, entry, current)

	seedPrefetchAt(t, r, prefetchQuestion("while-disabled.test."), 300, time.Now())
	stop = StartSystemPrefetch()
	t.Cleanup(stop)
	require.Equal(t, "while-disabled.test.", waitPrefetch(t, calls))
	r.cacheMu.Lock()
	scheduled := r.prefetcher.tasks[key].entry
	r.cacheMu.Unlock()
	require.Same(t, entry, scheduled)
}

func BenchmarkPrefetchScheduling(b *testing.B) {
	for _, size := range []int{4096, 16384, 65536} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			r := NewResolverFromClient(nil)
			r.cache = r.newCache(Config{CacheMaxSize: size})
			when := time.Now().Add(time.Hour)
			keys := make([]string, size)
			for i := range keys {
				query := prefetchQuestion(fmt.Sprintf("%d.test.", i))
				keys[i] = query.Question[0].String()
				seedPrefetchAt(b, r, query, 7200, when)
			}
			s := r.initPrefetch()
			scan := func() {
				now := time.Now()
				r.cache.Range(func(_ string, entry *cacheEntry) {
					if entry.query != nil && !now.Before(entry.nextRefresh) {
						panic("unexpected due entry")
					}
				})
			}
			heapNext := func() {
				r.cacheMu.Lock()
				due := !time.Now().Before(s.next())
				r.cacheMu.Unlock()
				if due {
					panic("unexpected due entry")
				}
			}
			for _, test := range []struct {
				name  string
				check func()
			}{
				{"scan", scan},
				{"heap-next", heapNext},
			} {
				b.Run(test.name, func(b *testing.B) {
					for i := 0; i < b.N; i++ {
						test.check()
					}
				})
				b.Run(test.name+"-mixed", func(b *testing.B) {
					b.RunParallel(func(pb *testing.PB) {
						for i := 0; pb.Next(); i++ {
							if i%64 == 0 {
								test.check()
							} else {
								r.cacheMu.Lock()
								r.cache.GetWithExpire(keys[i%size])
								r.cacheMu.Unlock()
							}
						}
					})
				})
			}
			b.Run("heap-update", func(b *testing.B) {
				earlier := &cacheEntry{query: prefetchQuestion("earlier.test."), nextRefresh: when.Add(-time.Second)}
				later := &cacheEntry{query: prefetchQuestion("later.test."), nextRefresh: when.Add(time.Second)}
				entries := []*cacheEntry{earlier, later}
				for i := 0; i < b.N; i++ {
					r.cacheMu.Lock()
					s.set(keys[i%size], entries[i/size%2])
					r.cacheMu.Unlock()
				}
			})
		})
	}
}
