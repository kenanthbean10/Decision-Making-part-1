@"
-- Prosody configuration for SPADE
allow_registration = true
c2s_require_encryption = false
s2s_require_encryption = false
authentication = "internal_hashed"

modules_enabled = {
    "roster", "saslauth", "tls", "dialback", "disco",
    "carbons", "pep", "private", "blocklist", "vcard4",
    "vcard_legacy", "limits", "register", "mam",
    "csi_simple", "ping", "server_contact_info"
}

VirtualHost "localhost"
    enabled = true
"@ | Out-File -FilePath prosody.cfg.lua -Encoding utf8