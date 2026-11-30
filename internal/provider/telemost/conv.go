package telemost

import "hash/crc32"

func KCPConv(conferenceLink, namespace string) uint32 {
	conv := crc32.ChecksumIEEE([]byte(conferenceLink + "|" + namespace))
	if conv == 0 {
		conv = 1
	}
	return conv
}
