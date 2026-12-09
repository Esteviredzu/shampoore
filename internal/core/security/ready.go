package security

func readyOf(inner any) <-chan struct{} {
	if r, ok := inner.(interface{ Ready() <-chan struct{} }); ok {
		if ch := r.Ready(); ch != nil {
			return ch
		}
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}
