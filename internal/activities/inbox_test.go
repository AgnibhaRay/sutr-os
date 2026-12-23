package activities

import "testing"

func TestDDQ4_SenderMatches(t *testing.T) {
	cases := []struct {
		name          string
		sender        string
		expectedName  string
		expectedPhone string
		want          bool
	}{
		{"exact_phone_with_prefix", "+91-98300-20001", "Rafiq", "+91-98300-20001", true},
		{"phone_digits_normalized", "9830020001", "Rafiq", "+91-98300-20001", true},
		{"spoofed_unknown_phone", "+91-99999-88888", "Rafiq", "+91-98300-20001", false},
		{"phone_when_no_phone_on_file", "+91-99999-88888", "Sohan Exports", "", false},
		{"registered_name_match", "Rafiq", "Rafiq", "+91-98300-20001", true},
		{"registered_buyer_name", "Sohan Exports", "Sohan Exports", "+91-98310-55555", true},
		{"stranger_name", "Random Attacker", "Rafiq", "+91-98300-20001", false},
		{"unknown_literal", "unknown", "Rafiq", "+91-98300-20001", false},
		{"empty_sender", "", "Rafiq", "+91-98300-20001", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := senderMatches(tc.sender, tc.expectedName, tc.expectedPhone); got != tc.want {
				t.Fatalf("senderMatches(%q, %q, %q) = %v, want %v", tc.sender, tc.expectedName, tc.expectedPhone, got, tc.want)
			}
		})
	}
}
