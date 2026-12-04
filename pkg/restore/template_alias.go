package restore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func templateIdentityName(identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:])
}

func privateTemplateDirectory(dir string) error {
	var st unix.Stat_t
	if err := unix.Lstat(dir, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("template memory cache must be an owner-private directory")
	}
	return nil
}

// An alias is a single-hop, owner-private capability published only after the
// authenticated snapshot dependency was ingested without changing its memory.
// It contains a cache basename, never a caller-controlled path or RAM bytes.
func readTemplateAlias(dir, name string) (string, error) {
	if err := privateTemplateDirectory(dir); err != nil {
		return "", err
	}
	fd, err := unix.Open(filepath.Join(dir, name+".alias"), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	f := os.NewFile(uintptr(fd), "template-alias")
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return "", err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0777 != 0400 || st.Uid != uint32(os.Geteuid()) || st.Size != 64 {
		return "", fmt.Errorf("invalid template alias")
	}
	b, err := io.ReadAll(io.LimitReader(f, 65))
	if err != nil {
		return "", err
	}
	if len(b) != 64 || strings.ToLower(string(b)) != string(b) {
		return "", fmt.Errorf("invalid template alias target")
	}
	if _, err := hex.DecodeString(string(b)); err != nil {
		return "", err
	}
	return filepath.Join(dir, string(b)+".ram"), nil
}

// No material is created on a miss. Aliases do not pin or duplicate the RAM
// carrier; eviction remains governed by its original lease and budget.
func publishTemplateAlias(ctx context.Context, root, diskRoot, from, to string, size uint64) error {
	if from == to {
		return nil
	}
	stream, err := cachedComparisonMemory(ctx, root, diskRoot, from, size)
	if err != nil || stream == nil {
		return err
	}
	defer stream.Close()
	source := stream.(*templateComparison)
	dir := filepath.Dir(source.file.Name())
	if err := privateTemplateDirectory(dir); err != nil {
		return err
	}
	target := strings.TrimSuffix(filepath.Base(source.file.Name()), ".ram")
	if len(target) != 64 {
		return fmt.Errorf("invalid template alias source")
	}
	name := templateIdentityName(to)
	existing, err := readTemplateAlias(dir, name)
	if err != nil {
		return err
	}
	if existing != "" {
		if existing != source.file.Name() {
			return fmt.Errorf("conflicting template alias")
		}
		return nil
	}
	f, err := os.CreateTemp(dir, ".alias-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.WriteString(target)
	err = errors.Join(writeErr, f.Chmod(0400), f.Sync(), f.Close())
	if err != nil {
		return err
	}
	path := filepath.Join(dir, name+".alias")
	if err = os.Link(f.Name(), path); err != nil {
		if !os.IsExist(err) {
			return err
		}
		existing, err = readTemplateAlias(dir, name)
		if err != nil {
			return err
		}
		if existing != source.file.Name() {
			return fmt.Errorf("conflicting template alias")
		}
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
