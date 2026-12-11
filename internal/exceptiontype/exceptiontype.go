package exceptiontype

import (
	"errors"
	"fmt"
)

type named struct {
	error
	name string
}

func (n named) Unwrap() error { return n.error }

func (n named) ExceptionType() string { return n.name }

func With(err error, name string) error { return named{error: err, name: name} }

func Of(err error) string {
	var n interface{ ExceptionType() string }
	if errors.As(err, &n) {
		return n.ExceptionType()
	}
	return fmt.Sprintf("%T", err)
}
