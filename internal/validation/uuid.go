package validation

import (
	"regexp"

	"github.com/google/uuid"
)

const UUIDPattern = `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`

var uuidPattern = regexp.MustCompile(UUIDPattern)

func ParseUUID(value string) (uuid.UUID, bool) {
	if !uuidPattern.MatchString(value) {
		return uuid.Nil, false
	}

	id, err := uuid.Parse(value)
	return id, err == nil
}
