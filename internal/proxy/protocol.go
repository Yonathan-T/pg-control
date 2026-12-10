package proxy

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	SSLRequestCode  uint32 = 80877103
	ProtocolVersion uint32 = 196608
	maxPacketSize   uint32 = 64 * 1024 * 1024
)

type Message struct {
	Type    byte
	Payload []byte
}

func ReadStartupPacket(r io.Reader) ([]byte, uint32, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, 0, err
	}
	length := binary.BigEndian.Uint32(lenBuf[:])
	if length < 8 || length > maxPacketSize {
		return nil, 0, fmt.Errorf("invalid startup packet length: %d", length)
	}
	pkt := make([]byte, length)
	copy(pkt[:4], lenBuf[:])
	if _, err := io.ReadFull(r, pkt[4:]); err != nil {
		return nil, 0, err
	}
	code := binary.BigEndian.Uint32(pkt[4:8])
	return pkt, code, nil
}

func ReadMessage(r io.Reader) (*Message, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	msgType := header[0]
	length := binary.BigEndian.Uint32(header[1:5])
	if length < 4 || length > maxPacketSize {
		return nil, fmt.Errorf("invalid message length: %d", length)
	}
	payload := make([]byte, length-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return &Message{
		Type:    msgType,
		Payload: payload,
	}, nil
}

func (m *Message) WriteTo(w io.Writer) error {
	var header [5]byte
	header[0] = m.Type
	binary.BigEndian.PutUint32(header[1:5], uint32(4+len(m.Payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(m.Payload) > 0 {
		if _, err := w.Write(m.Payload); err != nil {
			return err
		}
	}
	return nil
}
