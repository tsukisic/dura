package session

// CanPlaceCompaction reports whether the active branch still descends from
// tail and the selected cut remains in its model context.
func (s *Session) CanPlaceCompaction(tail, firstKept string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history.CanPlaceCompaction(tail, firstKept)
}
