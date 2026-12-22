package main

import (
	"bytes"
	"encoding/json"
	"net/http"
)

// Keep provider-specific parts, grounding, safety metadata and signatures intact.
// Native Gemini SSE ends at EOF, without an OpenAI [DONE] record.
func relayNative(res *http.Response, w *sink, stream bool) error {
	finished := false
	emit := func(b []byte) error {
		var event struct {
			Error          any
			Candidates     []struct{ FinishReason string }
			PromptFeedback struct{ BlockReason string }
		}
		if json.Unmarshal(b, &event) != nil || event.Error != nil {
			return errReply
		}
		for _, c := range event.Candidates {
			if c.FinishReason != "" {
				finished = true
			}
		}
		if event.PromptFeedback.BlockReason != "" {
			finished = true
		}
		if !stream {
			if !finished {
				return errReply
			}
			return w.write(b, true)
		}
		buf := bytes.NewBufferString("data: ")
		if json.Compact(buf, b) != nil {
			return errReply
		}
		buf.WriteString("\n\n")
		return w.write(buf.Bytes(), true)
	}
	if !stream {
		b, err := readJSON(res.Body)
		if err != nil {
			return err
		}
		return emit(b)
	}
	err := events(res.Body, func(b []byte) (bool, error) {
		if string(b) == "[DONE]" && finished {
			return true, nil
		}
		return false, emit(b)
	})
	if err == errCleanSSEEnd && finished {
		return nil
	}
	return err
}
