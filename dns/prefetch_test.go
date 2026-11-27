package dns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/fakeip"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/trie"
	C "github.com/metacubex/mihomo/constant"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type prefetchTestClient func(context.Context, *D.Msg) (*D.Msg, error)

func (c prefetchTestClient) ExchangeContext(ctx context.Context, query *D.Msg) (*D.Msg, error) {
	return c(ctx, query)
}

func (prefetchTestClient) Address() string  { return "mock" }
func (prefetchTestClient) ResetConnection() {}

func prefetchQuestion(name string) *D.Msg {
	return new(D.Msg).SetQuestion(name, D.TypeA)
}

func prefetchReply(query *D.Msg, ttl uint32, last byte) *D.Msg {
	msg := new(D.Msg).SetReply(query)
	msg.Answer = []D.RR{&D.A{
		Hdr: D.RR_Header{Name: query.Question[0].Name, Rrtype: D.TypeA, Class: D.ClassINET, Ttl: ttl},
		A:   net.IPv4(192, 0, 2, last),
	}}
	return msg
}

func seedPrefetch(t testing.TB, r *Resolver, query *D.Msg, ttl uint32) *cacheEntry {
	t.Helper()
	return seedPrefetchAt(t, r, query, ttl, time.Time{})
}

func seedPrefetchAt(t testing.TB, r *Resolver, query *D.Msg, ttl uint32, when time.Time) *cacheEntry {
	t.Helper()
	entry, expire := newCacheEntry(query.Question[0], prefetchReply(query, ttl, 1), query)
	require.NotNil(t, entry)
	if !when.IsZero() {
		entry.nextRefresh = when
	}
	r.cacheMu.Lock()
	r.setCacheEntry(query.Question[0].String(), entry, expire)
	r.cacheMu.Unlock()
	return entry
}

func waitPrefetch[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(6 * time.Second):
		t.Fatal("timed out waiting for DNS query")
		var zero T
		return zero
	}
}

func TestPrefetchDisabled(t *testing.T) {
	ctx := context.Background()
	calls := make(chan struct{}, 4)
	r := NewResolver(Config{})
	r.main = []dnsClient{prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
		calls <- struct{}{}
		return prefetchReply(query, 300, 1), nil
	})}
	query := prefetchQuestion("disabled.test.")
	key := query.Question[0].String()

	_, err := r.ExchangeContext(ctx, query)
	require.NoError(t, err)
	waitPrefetch(t, calls)
	entry, _, ok := r.cache.PeekWithExpire(key)
	require.True(t, ok)
	require.Nil(t, r.stopPrefetch)
	require.Nil(t, r.prefetcher)
	require.Nil(t, entry.query)
	require.Empty(t, calls)

	r.cache.SetWithExpire(key, entry, time.Now().Add(-time.Second))
	msg, err := r.ExchangeContext(ctx, query)
	require.NoError(t, err)
	require.EqualValues(t, 1, msg.Answer[0].Header().Ttl)
	waitPrefetch(t, calls)
}

func TestPrefetchHalfTTL(t *testing.T) {
	ctx := context.Background()
	calls := 0
	r := NewResolverFromClient(prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
		calls++
		return prefetchReply(query, uint32(300*calls), byte(calls)), nil
	}))
	r.prefetchQueries = true
	scheduler := r.initPrefetch()
	query := prefetchQuestion("ttl.test.")
	key := query.Question[0].String()
	_, err := r.ExchangeContext(ctx, query)
	require.NoError(t, err)

	for i := 1; i <= 3; i++ {
		entry, expire, ok := r.cache.PeekWithExpire(key)
		require.True(t, ok)
		require.EqualValues(t, 300*i, entry.msg.Answer[0].Header().Ttl)
		require.Equal(t, net.IPv4(192, 0, 2, byte(i)), entry.msg.Answer[0].(*D.A).A)
		require.True(t, entry.nextRefresh.Add(time.Duration(150*i)*time.Second).Truncate(time.Second).Equal(expire))
		require.Equal(t, entry.nextRefresh, scheduler.next())
		require.Equal(t, i, calls)
		r.prefetch(ctx, key, entry)
		require.Equal(t, i+1, calls)
	}
}

func TestPrefetchShortTTLKeepsFractionalDeadline(t *testing.T) {
	query := prefetchQuestion("short-ttl.test.")
	for _, ttl := range []uint32{1, 2} {
		before := time.Now()
		entry, expire := newCacheEntry(query.Question[0], prefetchReply(query, ttl, 1), query)
		halfTTL := time.Duration(ttl) * time.Second / 2
		require.Equal(t, halfTTL, expire.Sub(entry.nextRefresh))
		require.False(t, entry.nextRefresh.Before(before.Add(halfTTL)))
	}
}

func TestPrefetchTimerAndStop(t *testing.T) {
	calls := make(chan int, 3)
	stopped := make(chan struct{})
	n := 0
	r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
		n++
		calls <- n
		if n == 3 {
			<-ctx.Done()
			close(stopped)
		}
		return prefetchReply(query, 2, byte(n)), nil
	}))
	query := prefetchQuestion("timer.test.")
	seedPrefetch(t, r, query, 2)
	stop := startPrefetch(r)
	t.Cleanup(stop)
	for i := 1; i <= 3; i++ {
		require.Equal(t, i, waitPrefetch(t, calls))
	}
	stop()
	waitPrefetch(t, stopped)
	require.Nil(t, r.prefetcher)
	entry, _, ok := r.cache.PeekWithExpire(query.Question[0].String())
	require.True(t, ok)
	require.Equal(t, net.IPv4(192, 0, 2, 2), entry.msg.Answer[0].(*D.A).A)
}

func TestPrefetchRetriesOnlyAfterCooldown(t *testing.T) {
	for _, failure := range []string{"upstream error", "zero TTL", "uncacheable response"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			calls := 0
			upstream := prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
				calls++
				if calls == 1 {
					switch failure {
					case "upstream error":
						return nil, errors.New("upstream unavailable")
					case "zero TTL":
						return prefetchReply(query, 0, 2), nil
					}
				}
				return prefetchReply(query, 600, 3), nil
			})
			r := NewResolverFromClient(upstream)
			scheduler := r.initPrefetch()
			if failure == "uncacheable response" {
				r.main[0] = newRCodeClient("server_failure")
			}
			query := prefetchQuestion("failure.test.")
			key := query.Question[0].String()
			old := seedPrefetch(t, r, query, 1)
			_, expire, _ := r.cache.PeekWithExpire(key)
			r.prefetch(ctx, key, old)
			retrying, expiresAfterFailure, ok := r.cache.PeekWithExpire(key)
			require.True(t, ok)
			require.True(t, expiresAfterFailure.Equal(expire))
			require.Same(t, old.msg, retrying.msg)
			require.WithinDuration(t, time.Now().Add(prefetchRetryDelay), retrying.nextRefresh, time.Second)
			require.Equal(t, retrying.nextRefresh, scheduler.next())

			r.main[0] = upstream
			beforeRetry := calls
			r.prefetch(ctx, key, retrying)
			require.Equal(t, beforeRetry+1, calls)
			fresh, newExpire, ok := r.cache.PeekWithExpire(key)
			require.True(t, ok)
			require.EqualValues(t, 600, fresh.msg.Answer[0].Header().Ttl)
			require.True(t, newExpire.After(expire))
			require.Equal(t, fresh.nextRefresh, scheduler.next())
		})
	}
}

func TestPrefetchPreservesEvictionOrder(t *testing.T) {
	for _, algorithm := range []string{"lru", "arc"} {
		t.Run(algorithm, func(t *testing.T) {
			r := NewResolverFromClient(prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
				return prefetchReply(query, 600, 2), nil
			}))
			r.cache = r.newCache(Config{CacheAlgorithm: algorithm, CacheMaxSize: 2})
			oldest := prefetchQuestion("oldest.test.")
			newest := prefetchQuestion("newest.test.")
			oldestKey := oldest.Question[0].String()
			newestKey := newest.Question[0].String()
			old := seedPrefetch(t, r, oldest, 2)
			seedPrefetch(t, r, newest, 600)
			if algorithm == "arc" {
				// Leave the old entry in T1 and promote the new entry to T2.
				r.cache.GetWithExpire(newestKey)
			}
			r.prefetch(context.Background(), oldestKey, old)
			entry, _, ok := r.cache.PeekWithExpire(oldestKey)
			require.True(t, ok)
			require.EqualValues(t, 600, entry.msg.Answer[0].Header().Ttl)
			seedPrefetch(t, r, prefetchQuestion("third.test."), 600)
			_, _, ok = r.cache.PeekWithExpire(oldestKey)
			require.False(t, ok)
			_, _, ok = r.cache.PeekWithExpire(newestKey)
			require.True(t, ok)
		})
	}
}

func TestPrefetchDiscardsObsoleteResults(t *testing.T) {
	for _, algorithm := range []string{"lru", "arc"} {
		for _, action := range []string{"evict", "clear", "reinsert", "overwrite"} {
			t.Run(algorithm+"/"+action, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				started, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
					close(started)
					select {
					case <-finish:
					case <-ctx.Done():
					}
					return prefetchReply(query, 600, 2), nil
				}))
				r.cache = r.newCache(Config{CacheAlgorithm: algorithm, CacheMaxSize: 1})
				query := prefetchQuestion("obsolete.test.")
				key := query.Question[0].String()
				old := seedPrefetch(t, r, query, 2)
				go func() {
					defer close(done)
					r.prefetch(ctx, key, old)
				}()
				waitPrefetch(t, started)

				var expected *cacheEntry
				switch action {
				case "evict":
					r.cache.GetWithExpire(key) // ARC moves the victim to T2, then evicts it to B2.
					seedPrefetch(t, r, prefetchQuestion("instead.test."), 300)
				case "clear":
					r.ClearCache()
				case "reinsert":
					r.ClearCache()
					expected = seedPrefetch(t, r, query, 300)
				case "overwrite":
					expected = seedPrefetch(t, r, query, 300)
				}
				close(finish)
				waitPrefetch(t, done)
				entry, _, ok := r.cache.PeekWithExpire(key)
				if expected == nil {
					require.False(t, ok)
				} else {
					require.True(t, ok)
					require.Same(t, expected, entry)
				}
			})
		}
	}
}

func TestPrefetchSharesInflightQuery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-finish:
		case <-ctx.Done():
		}
		return prefetchReply(query, 600, 2), nil
	}))
	query := prefetchQuestion("singleflight.test.")
	old := seedPrefetch(t, r, query, 2)
	go func() {
		defer close(done)
		r.prefetch(ctx, query.Question[0].String(), old)
	}()
	waitPrefetch(t, started)

	// A canceled caller still enters Singleflight before returning.
	clientCtx, cancelClient := context.WithCancel(ctx)
	cancelClient()
	_, err := r.exchangeWithoutCache(clientCtx, query, 0, false)
	require.ErrorIs(t, err, context.Canceled)
	close(finish)
	waitPrefetch(t, done)
	require.EqualValues(t, 1, calls.Load())
}

type joinedQueryContext struct {
	context.Context
	joined chan struct{}
}

func (ctx joinedQueryContext) Done() <-chan struct{} {
	// The resolver evaluates Done after registering the Singleflight waiter.
	close(ctx.joined)
	return ctx.Context.Done()
}

func TestPrefetchServesAndCachesClientMiss(t *testing.T) {
	for _, algorithm := range []string{"lru", "arc"} {
		for _, action := range []string{"evict", "clear before miss", "clear after miss", "new miss after clear", "newer entry"} {
			t.Run(algorithm+"/"+action, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				started, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var calls atomic.Int32
				r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
					if calls.Add(1) == 1 {
						close(started)
					}
					select {
					case <-finish:
						return prefetchReply(query, 600, 2), nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}))
				r.cache = r.newCache(Config{CacheAlgorithm: algorithm, CacheMaxSize: 1})
				s := r.initPrefetch()
				query := prefetchQuestion("shared-miss.test.")
				key := query.Question[0].String()
				old := seedPrefetch(t, r, query, 2)
				go func() {
					defer close(done)
					r.prefetch(ctx, key, old)
				}()
				waitPrefetch(t, started)

				if action == "clear before miss" {
					r.ClearCache()
				} else {
					r.cacheMu.Lock()
					r.cache.GetWithExpire(key)
					r.cacheMu.Unlock()
					seedPrefetch(t, r, prefetchQuestion("eviction.test."), 300)
				}
				join := func() <-chan result {
					joined := make(chan struct{})
					replies := make(chan result, 1)
					go func() {
						msg, err := r.ExchangeContext(joinedQueryContext{ctx, joined}, query)
						replies <- result{Msg: msg, Error: err}
					}()
					waitPrefetch(t, joined)
					return replies
				}
				waiters := []<-chan result{join()}
				var newer *cacheEntry
				switch action {
				case "clear after miss":
					r.ClearCache()
				case "new miss after clear":
					r.ClearCache()
					waiters = append(waiters, join())
				case "newer entry":
					newer = seedPrefetch(t, r, query, 300)
				}
				close(finish)
				for _, waiter := range waiters {
					reply := waitPrefetch(t, waiter)
					require.NoError(t, reply.Error)
					require.Equal(t, net.IPv4(192, 0, 2, 2), reply.Msg.Answer[0].(*D.A).A)
				}
				waitPrefetch(t, done)
				require.EqualValues(t, 1, calls.Load())

				entry, _, ok := r.cache.PeekWithExpire(key)
				switch action {
				case "clear after miss":
					require.False(t, ok)
					require.NotContains(t, s.tasks, key)
				case "newer entry":
					require.Same(t, newer, entry)
					require.Same(t, newer, s.tasks[key].entry)
				default:
					require.True(t, ok)
					require.Equal(t, net.IPv4(192, 0, 2, 2), entry.msg.Answer[0].(*D.A).A)
					require.Same(t, old.query, entry.query)
					require.Same(t, entry, s.tasks[key].entry)
				}
			})
		}
	}
}

func TestPrefetchSkipsForegroundQuery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, finish, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var calls atomic.Int32
	r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-finish:
			return prefetchReply(query, 600, 2), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	query := prefetchQuestion("foreground.test.")
	key := query.Question[0].String()
	old := seedPrefetchAt(t, r, query, 2, time.Now())
	r.prefetchQueries = true
	go func() {
		_, err := r.exchangeWithoutCache(ctx, query, 0, true)
		done <- err
	}()
	waitPrefetch(t, started)
	stop := startPrefetch(r)
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		r.cacheMu.Lock()
		defer r.cacheMu.Unlock()
		task := r.prefetcher.tasks[key]
		return task.index >= 0 && task.entry == old && task.when.After(old.nextRefresh)
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 1, calls.Load())
	close(finish)
	require.NoError(t, waitPrefetch(t, done))
	r.cacheMu.Lock()
	current, _, _ := r.cache.PeekWithExpire(key)
	next := r.prefetcher.next()
	r.cacheMu.Unlock()
	require.NotSame(t, old, current)
	require.Equal(t, current.nextRefresh, next)
}

func TestPrefetchLimitsConcurrency(t *testing.T) {
	require.Equal(t, 64, prefetchConcurrency)
	var active, maxActive atomic.Int32
	started := make(chan struct{}, prefetchConcurrency+2)
	finish := make(chan struct{}, 2)
	r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
		defer active.Add(-1)
		n := active.Add(1)
		for peak := maxActive.Load(); n > peak && !maxActive.CompareAndSwap(peak, n); peak = maxActive.Load() {
		}
		started <- struct{}{}
		select {
		case <-finish:
		case <-ctx.Done():
		}
		return prefetchReply(query, 600, 2), nil
	}))
	when := time.Now()
	for i := 0; i < cap(started); i++ {
		seedPrefetchAt(t, r, prefetchQuestion(fmt.Sprintf("worker-%d.test.", i)), 2, when)
	}
	stop := startPrefetch(r)
	t.Cleanup(stop)
	for i := 0; i < prefetchConcurrency; i++ {
		waitPrefetch(t, started)
	}
	r.cacheMu.Lock()
	pending, running := len(r.prefetcher.queue), r.prefetcher.active
	r.cacheMu.Unlock()
	require.Equal(t, 2, pending)
	require.Equal(t, prefetchConcurrency, running)
	for i := 0; i < 2; i++ {
		finish <- struct{}{}
		waitPrefetch(t, started)
	}
	stop()
	require.EqualValues(t, prefetchConcurrency, maxActive.Load())
	require.Zero(t, active.Load())
	require.Empty(t, started)
}

type prefetchTestDomain string

func (d prefetchTestDomain) MatchDomain(s string) bool { return string(d) == s }

func prefetchUDPServer(t *testing.T, value byte) (NameServer, <-chan *D.Msg) {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	ready, done := make(chan struct{}), make(chan struct{})
	queries := make(chan *D.Msg, 8)
	server := &D.Server{
		PacketConn:        conn,
		NotifyStartedFunc: func() { close(ready) },
		Handler: D.HandlerFunc(func(w D.ResponseWriter, q *D.Msg) {
			queries <- q
			_ = w.WriteMsg(prefetchReply(q, 300, value))
		}),
	}
	go func() {
		defer close(done)
		_ = server.ActivateAndServe()
	}()
	waitPrefetch(t, ready)
	t.Cleanup(func() {
		require.NoError(t, server.Shutdown())
		waitPrefetch(t, done)
	})
	return NameServer{Net: "udp", Addr: conn.LocalAddr().String()}, queries
}

func TestPrefetchResolverPaths(t *testing.T) {
	ctx := context.Background()
	main, mainQueries := prefetchUDPServer(t, 1)
	proxy, proxyQueries := prefetchUDPServer(t, 2)
	direct, directQueries := prefetchUDPServer(t, 3)
	bootstrap, bootstrapQueries := prefetchUDPServer(t, 4)
	policy, policyQueries := prefetchUDPServer(t, 5)
	fallback, fallbackQueries := prefetchUDPServer(t, 6)
	rs := NewResolver(Config{
		Main:                 []NameServer{main},
		ProxyServer:          []NameServer{proxy},
		DirectServer:         []NameServer{direct},
		Default:              []NameServer{bootstrap},
		Policy:               []Policy{{Domain: "policy.test", NameServers: []NameServer{policy}}},
		Fallback:             []NameServer{fallback},
		FallbackDomainFilter: []C.DomainMatcher{prefetchTestDomain("fallback.test")},
		FallbackLazyQuery:    true,
		PrefetchDomain:       true,
	})
	t.Cleanup(rs.StopPrefetch)

	for _, test := range []struct {
		resolver *Resolver
		name     string
		queries  <-chan *D.Msg
		last     byte
	}{
		{rs.Resolver, "shared.test.", mainQueries, 1},
		{rs.ProxyResolver, "shared.test.", proxyQueries, 2},
		{rs.DirectResolver, "shared.test.", directQueries, 3},
		{rs.defaultResolver, "shared.test.", bootstrapQueries, 4},
		{rs.Resolver, "policy.test.", policyQueries, 5},
		{rs.Resolver, "fallback.test.", fallbackQueries, 6},
	} {
		t.Run(test.name+net.IPv4(192, 0, 2, test.last).String(), func(t *testing.T) {
			query := prefetchQuestion(test.name)
			key := query.Question[0].String()
			prefix := netip.MustParsePrefix("203.0.113.0/24")
			setEdns0Subnet(query, prefix, false)
			msg, err := test.resolver.ExchangeContext(ctx, query)
			require.NoError(t, err)
			require.Equal(t, net.IPv4(192, 0, 2, test.last).To4(), msg.Answer[0].(*D.A).A)
			waitPrefetch(t, test.queries)
			entry, _, ok := test.resolver.cache.PeekWithExpire(key)
			require.True(t, ok)
			test.resolver.prefetch(ctx, key, entry)
			refresh := waitPrefetch(t, test.queries)
			require.Equal(t, query.Question, refresh.Question)
			opt := refresh.IsEdns0()
			require.NotNil(t, opt)
			subnet := opt.Option[0].(*D.EDNS0_SUBNET)
			require.Equal(t, prefix.Addr().AsSlice(), []byte(subnet.Address.To4()))
			require.EqualValues(t, prefix.Bits(), subnet.SourceNetmask)
		})
	}
}

func TestPrefetchDoesNotCacheFakeIPOrHosts(t *testing.T) {
	ctx := context.Background()
	prefix := netip.MustParsePrefix("198.18.0.0/16")
	pool, err := fakeip.New(fakeip.Options{IPNet: prefix, Size: 10})
	require.NoError(t, err)
	oldHosts := resolver.DefaultHosts
	t.Cleanup(func() { resolver.DefaultHosts = oldHosts })
	hosts := trie.New[resolver.HostValue]()
	ip := netip.MustParseAddr("192.0.2.9")
	value, err := resolver.NewHostValueByIPs([]netip.Addr{ip})
	require.NoError(t, err)
	require.NoError(t, hosts.Insert("hosts.test", value))
	resolver.DefaultHosts = resolver.NewHosts(hosts)
	r := NewResolver(Config{PrefetchDomain: true})
	t.Cleanup(r.StopPrefetch)
	service := NewService(r, NewEnhancer(EnhancerConfig{
		EnhancedMode:  C.DNSFakeIP,
		FakeIPPool:    pool,
		FakeIPSkipper: &fakeip.Skipper{},
		UseHosts:      true,
	}))

	msg, err := service.ServeMsg(ctx, prefetchQuestion("fake.test."))
	require.NoError(t, err)
	fake, ok := netip.AddrFromSlice(msg.Answer[0].(*D.A).A)
	require.True(t, ok)
	require.True(t, prefix.Contains(fake.Unmap()))
	msg, err = service.ServeMsg(ctx, prefetchQuestion("hosts.test."))
	require.NoError(t, err)
	require.Equal(t, ip.AsSlice(), []byte(msg.Answer[0].(*D.A).A.To4()))
	r.cache.Range(func(key string, _ *cacheEntry) { t.Errorf("unexpected real DNS cache entry %s", key) })
}

func TestPrefetchBootstrapLookupLeavesCacheOrderAndContentsAlone(t *testing.T) {
	ctx := context.Background()
	bootstrap := prefetchQuestion("bootstrap.test.")
	key := bootstrap.Question[0].String()
	calls := 0
	dependency := NewResolverFromClient(prefetchTestClient(func(_ context.Context, query *D.Msg) (*D.Msg, error) {
		calls++
		return prefetchReply(query, 600, 3), nil
	}))
	dependency.cache = dependency.newCache(Config{CacheMaxSize: 2})
	seedPrefetch(t, dependency, bootstrap, 300)
	seedPrefetch(t, dependency, prefetchQuestion("newer.test."), 300)
	r := NewResolverFromClient(prefetchTestClient(func(ctx context.Context, query *D.Msg) (*D.Msg, error) {
		if _, err := dependency.ExchangeContext(ctx, bootstrap); err != nil {
			return nil, err
		}
		return prefetchReply(query, 600, 2), nil
	}))

	query := prefetchQuestion("main.test.")
	mainKey := query.Question[0].String()
	old := seedPrefetch(t, r, query, 2)
	r.prefetch(ctx, mainKey, old)
	require.Zero(t, calls)
	seedPrefetch(t, dependency, prefetchQuestion("third.test."), 300)
	_, _, ok := dependency.cache.PeekWithExpire(key)
	require.False(t, ok)

	entry, _, ok := r.cache.PeekWithExpire(mainKey)
	require.True(t, ok)
	r.prefetch(ctx, mainKey, entry)
	require.Equal(t, 1, calls)
	_, _, ok = dependency.cache.PeekWithExpire(key)
	require.False(t, ok)
}
