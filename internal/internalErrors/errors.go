package internalErrors

import "errors"

var (
	ErrObjectRecordNotFound      = errors.New("object record not found")
	ErrObjectRecordInvalid       = errors.New("object record is invalid")
	ErrObjectRecordAlreadyExists = errors.New("object record already exists")
	ErrObjectRecordConflict      = errors.New("object record conflict")
)
