//go:build !unix

package opensandboxtool

import "os"

func checkNotHardLinked(os.FileInfo) error {
	return nil
}
