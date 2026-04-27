package event

type Event struct {
	Topic   string
	Payload map[string]any
}
