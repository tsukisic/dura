//go:build linux

package memory

import (
	"os"
	"syscall"
	"time"
)

func stampFileIdentity(info os.FileInfo, st *fileStamp) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat == nil {
		return
	}
	st.ino = stat.Ino
	st.ctimeNano = time.Unix(stat.Ctim.Sec, stat.Ctim.Nsec).UnixNano()
	st.hasCtime = true
}
