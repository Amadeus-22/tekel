package leanfs

// syncDir is a no-op on Windows: a directory cannot be opened for fsync there
// (it fails with "Access denied"), and os.Rename already replaces the file
// through MoveFileEx, which NTFS journals.
func syncDir(string) error { return nil }
