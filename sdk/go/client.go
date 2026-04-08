package fozzy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func (c *Client) Request(payload any, out any) error {
	if c.HTTP == nil {
		c.HTTP = &http.Client{}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Post(c.BaseURL+"/v1/request", "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("request failed: status=%d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
