package clock

import "time"

// Clock abstracts time for tests.
type Clock interface {
	Now() time.Time
}

// Real uses system clock.
type Real struct{}

func (Real) Now() time.Time { return time.Now() }
