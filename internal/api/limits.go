package api

import "rl-probe/internal/domain"

// QueryLimiter bounds global concurrent query executions when MaxConcurrent > 0.
type QueryLimiter struct {
	sem chan struct{}
}

// NewQueryLimiter creates a non-blocking concurrency limiter. A limit <= 0 disables limiting.
func NewQueryLimiter(maxConcurrent int) *QueryLimiter {
	if maxConcurrent <= 0 {
		return &QueryLimiter{}
	}
	return &QueryLimiter{sem: make(chan struct{}, maxConcurrent)}
}

// TryAcquire attempts to acquire a slot without blocking.
func (l *QueryLimiter) TryAcquire() bool {
	if l == nil || l.sem == nil {
		return true
	}
	select {
	case l.sem <- struct{}{}:
		return true
	default:
		return false
	}
}

// Release frees an acquired concurrency slot.
func (l *QueryLimiter) Release() {
	if l == nil || l.sem == nil {
		return
	}
	select {
	case <-l.sem:
	default:
	}
}

// QueryOptions configures pagination and concurrency limits for query/users handlers.
type QueryOptions struct {
	DefaultPageSize int
	MaxPageSize     int
	Limiter         *QueryLimiter
}

func resolvePageBounds(reqLimit, reqOffset int, opts QueryOptions) (limit, offset int, active bool) {
	offset = reqOffset
	if offset < 0 {
		offset = 0
	}
	limit = reqLimit
	if limit <= 0 && opts.DefaultPageSize > 0 {
		limit = opts.DefaultPageSize
	}
	if opts.MaxPageSize > 0 && limit > opts.MaxPageSize {
		limit = opts.MaxPageSize
	}
	active = limit > 0 || offset > 0
	return limit, offset, active
}

func paginateRange(total, limit, offset int) (start, end int, meta *domain.PaginationMeta) {
	if offset > total {
		offset = total
	}
	start = offset
	if limit > 0 && start+limit < total {
		end = start + limit
	} else {
		end = total
	}
	return start, end, &domain.PaginationMeta{
		Total:   total,
		Limit:   limit,
		Offset:  offset,
		HasMore: end < total,
	}
}
