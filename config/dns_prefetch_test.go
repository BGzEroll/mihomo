package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseDNSPrefetchDomain(t *testing.T) {
	for _, test := range []struct {
		yaml    string
		enabled bool
		want    bool
	}{
		{"{}", false, true},
		{"dns: {enable: true}", true, true},
		{"dns: {enable: true, prefetch-domain: false}", true, false},
		{"dns: {enable: true, prefetch-domain: true}", true, true},
	} {
		t.Run(test.yaml, func(t *testing.T) {
			raw, err := UnmarshalRawConfig([]byte(test.yaml))
			require.NoError(t, err)
			dns, err := parseDNS(raw, nil)
			require.NoError(t, err)
			require.Equal(t, test.enabled, dns.Enable)
			require.Equal(t, test.want, dns.PrefetchDomain)
		})
	}
}
