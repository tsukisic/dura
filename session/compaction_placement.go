package session

import "slices"

// CanPlaceCompaction reports whether the active branch still descends from
// tail and the selected cut remains in its model context.
func (s *Session) CanPlaceCompaction(tail, firstKept string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	head := s.history.head()
	for id := head; id != ""; id = s.history.entries[s.history.byID[id]].ParentID {
		if id == tail {
			return slices.ContainsFunc(s.history.context(head), func(item contextItem) bool {
				return item.entryID == firstKept
			})
		}
	}
	return false
}
