package sdk

import "time"

// SavedSession describes a transcript available to the interactive resume picker.
type SavedSession struct {
	Path     string
	Name     string
	Engine   string
	Modified time.Time
}
