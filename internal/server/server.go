package server

type IServer interface {
	Call(peerId int, method string, args interface{}, reply interface{}) error
}
type Server struct {
}

func (s *Server) Call(peerId int, method string, args interface{}, reply interface{}) error {
	panic("implement me")
}
