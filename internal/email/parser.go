package email

import (
	"errors"
	"io"
	"net/mail"
	"strings"
)

type Parser struct{}

func NewParser() *Parser {
	return &Parser{}
}

var ErrInvalidSender = errors.New("invalid sender")

func (p *Parser) ParseSender(
	reader io.Reader,
) (string, error) {
	msg, err := mail.ReadMessage(reader)
	if err != nil {
		return "", err
	}

	addresses, err := msg.Header.AddressList("From")
	if err != nil {
		return "", ErrInvalidSender
	}

	if len(addresses) == 0 {
		return "", ErrInvalidSender
	}

	sender := strings.ToLower(strings.TrimSpace(addresses[0].Address))

	if sender == "" {
		return "", ErrInvalidSender
	}

	return sender, nil
}
