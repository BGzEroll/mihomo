package dns

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/resolver"

	D "github.com/miekg/dns"
)

const (
	prefetchInterval    = time.Second
	prefetchConcurrency = 64
	prefetchRetryDelay  = 30 * time.Second
)

type prefetchContextKey struct{}

func startPrefetch(resolvers ...*Resolver) func() {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, r := range resolvers {
		if r == nil {
			continue
		}
		wg.Add(1)
		go func(r *Resolver) {
			defer wg.Done()
			ticker := time.NewTicker(prefetchInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					r.prefetchScan(ctx, time.Now())
				}
			}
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

func (r *Resolver) prefetchScan(ctx context.Context, now time.Time) {
	type candidate struct {
		key   string
		entry *cacheEntry
	}
	var due []candidate
	r.cache.Range(func(key string, entry *cacheEntry) {
		if entry.query != nil && !now.Before(entry.nextRefresh) {
			due = append(due, candidate{key, entry})
		}
	})
	if len(due) == 0 {
		return
	}

	slots := make(chan struct{}, prefetchConcurrency)
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, item := range due {
		select {
		case <-ctx.Done():
			return
		case slots <- struct{}{}:
		}
		wg.Add(1)
		go func(item candidate) {
			defer wg.Done()
			defer func() { <-slots }()
			r.prefetch(ctx, item.key, item.entry)
		}(item)
	}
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
		if ctx.Err() != nil {
			return result, err
		}

		match := func(current *cacheEntry) bool { return current == old }
		if err == nil {
			result.prepareCache(old.query.Question[0], old.query, cacheable)
			if cacheable && result.entry != nil {
				r.cache.ReplaceIf(key, match, result.entry, result.expire)
				return result, nil
			}
		}
		retry := *old
		retry.nextRefresh = time.Now().Add(prefetchRetryDelay)
		r.cache.ReplaceIf(key, match, &retry, expire)
		return result, err
	})
}
