package netdial

import "testing"

func TestIsTUNInterfaceMatchesVPNDevices(t *testing.T) {
	cases := []struct {
		name string
		want bool
	}{
		{"tun0", true},
		{"tun", true},
		{"utun3", true},
		{"shampoore0", true},
		{"wg0", true},
		{"ppp0", true},
		{"wlan0", false},
		{"eth0", false},
		{"rmnet_data0", false},
		{"ccmni0", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := IsTUNInterface(tc.name); got != tc.want {
			t.Errorf("IsTUNInterface(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestPionNetInterfaceFilterDropsVPNDevices(t *testing.T) {
	network, err := NewPionNet()
	if err != nil {
		t.Fatalf("new pion net: %v", err)
	}
	filter := network.InterfaceFilter()
	if filter == nil {
		t.Fatal("pion net has no interface filter; ICE would gather on the TUN device")
	}
	if filter("shampoore0") {
		t.Fatal("interface filter kept the TUN device")
	}
	if !filter("wlan0") {
		t.Fatal("interface filter dropped a physical interface")
	}
}
