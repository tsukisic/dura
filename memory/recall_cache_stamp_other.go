//go:build !darwin && !linux

package memory

import "os"

func stampFileIdentity(_ os.FileInfo, st *fileStamp) {
	st.hasCtime = false
}
