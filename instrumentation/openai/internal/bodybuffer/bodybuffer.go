package bodybuffer

import "io"

func Read(body io.ReadCloser, limit int64) ([]byte, io.ReadCloser, error) {
	raw, err := io.ReadAll(io.LimitReader(body, limit+1))
	return raw, &replayBody{prefix: raw, body: body, err: err}, err
}

type replayBody struct {
	prefix []byte
	body   io.ReadCloser
	err    error
}

func (b *replayBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		if len(b.prefix) == 0 {
			b.prefix = nil
			err := b.err
			b.err = nil
			return n, err
		}
		return n, nil
	}
	if b.err != nil {
		err := b.err
		b.err = nil
		return 0, err
	}
	return b.body.Read(p)
}

func (b *replayBody) Close() error {
	return b.body.Close()
}
