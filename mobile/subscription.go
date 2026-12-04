package mobile

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
)

func ConfigLinks(subscription string) (string, error) {
	settings, err := app.ParseSubscriptionSource(subscription)
	if err != nil {
		return "", err
	}
	links := make([]string, 0, len(settings))
	for i, setting := range settings {
		if setting == nil {
			continue
		}
		userID := strings.TrimSpace(setting.UserID)
		if userID == "" {
			userID = app.TransportUserIDForKind(setting.Type, setting.Transport)
		}
		if userID != "" && strings.TrimSpace(setting.EncryptionPassword) == "" {
			return "", fmt.Errorf("mobile: config %d (%s) has user %q but no encryption_password", i, setting.Type, userID)
		}
		link, err := app.EncodeURL(setting)
		if err != nil {
			return "", fmt.Errorf("mobile: encode config %d: %w", i, err)
		}
		links = append(links, link)
	}
	if len(links) == 0 {
		return "", errors.New("mobile: subscription contains no configurations")
	}
	return strings.Join(links, "\n"), nil
}

func StartClientFromSubscription(subscription string, index int) string {
	return startClientLoad(subscriptionLoader(subscription, index), runSocks5, 0, 0)
}

func StartClientVPNFromSubscription(subscription string, index int, fd int, mtu int) string {
	if fd < 0 {
		return "shampoore: invalid TUN fd"
	}
	if mtu <= 0 {
		mtu = 1500
	}
	return startClientLoad(subscriptionLoader(subscription, index), runTUN, fd, mtu)
}

func subscriptionLoader(subscription string, index int) func() (*app.Settings, error) {
	return func() (*app.Settings, error) {
		settings, err := app.ParseSubscriptionSource(subscription)
		if err != nil {
			return nil, err
		}
		if index < 0 || index >= len(settings) {
			return nil, fmt.Errorf("mobile: subscription index %d is out of range (%d configs)", index, len(settings))
		}
		return settings[index], nil
	}
}
