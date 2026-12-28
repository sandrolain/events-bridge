package functionmanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const stateFile = "state.json"

// state is what a manager remembers between runs. It holds no environment value or other secret.
type state struct {
	Revision      string `json:"revision"`
	Image         string `json:"image"`
	PreviousImage string `json:"previousImage,omitempty"`
	Dockerfile    string `json:"dockerfile"`
}

// readState returns the state in dir, or an empty one when there is none.
func readState(dir, repository string) (state, error) {
	data, err := os.ReadFile(filepath.Join(dir, stateFile)) //nolint:gosec // the path is built from a validated name
	if errors.Is(err, fs.ErrNotExist) {
		return state{}, nil
	}
	if err != nil {
		return state{}, err
	}
	var result state
	if err := json.Unmarshal(data, &result); err != nil {
		return state{}, fmt.Errorf("decode function state: %w", err)
	}
	// Only an image of this function is ever started from the file.
	if result.Revision == "" || !strings.HasPrefix(result.Image, repository) ||
		result.PreviousImage != "" && !strings.HasPrefix(result.PreviousImage, repository) {
		return state{}, errors.New("function state is not valid")
	}
	return result, nil
}

// writeState replaces the state file in one step.
func writeState(dir string, value state) (resultErr error) {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".state-") // mode 0600
	if err != nil {
		return err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, os.Remove(file.Name()))
		}
	}()
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(dir, stateFile))
}

// imageRepository is the prefix of every image reference of a function.
func imageRepository(owner, name string) string {
	return "events-bridge-function/" + owner + "/" + name + ":"
}
