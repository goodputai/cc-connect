package feishu

import (
	"testing"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func TestScheduledSessionGroup(t *testing.T) {
	p := &Platform{platformName: "feishu"}
	p2p := "p2p"
	p2pKey := p.makeSessionKey(&larkim.EventMessage{ChatType: &p2p}, "oc_p2p", "ou_user")
	lark := &Platform{platformName: "lark"}
	for _, tc := range []struct {
		name, key, chat string
		platform        *Platform
		independent     bool
	}{
		{name: "group", key: "feishu:oc_group:ou_user", chat: "feishu:oc_group"},
		{name: "shared_group", key: "feishu:oc_group", chat: "feishu:oc_group"},
		{name: "thread", key: "feishu:oc_group:thread:omt_topic", chat: "feishu:oc_group", independent: true},
		{name: "root", key: "feishu:oc_group:root:om_msg", chat: "feishu:oc_group", independent: true},
		{name: "p2p", key: p2pKey, chat: "feishu:oc_p2p"},
		{name: "private_user_address", key: "feishu:ou_user:ou_user"},
		{name: "invalid_chat_prefix", key: "feishu:not_oc_group:ou_user"},
		{name: "empty_chat_id", key: "feishu:oc_:ou_user"},
		{name: "invalid_thread_anchor", key: "feishu:oc_group:thread:ou_bot", chat: "feishu:oc_group"},
		{name: "empty_thread_anchor", key: "feishu:oc_group:thread:omt_", chat: "feishu:oc_group"},
		{name: "invalid_root_anchor", key: "feishu:oc_group:root:om_msg:ou_bot", chat: "feishu:oc_group"},
		{name: "other_platform", key: "slack:oc_group:ou_user"},
		{name: "different_adapter_name", key: "lark:oc_group:ou_user"},
		{name: "lark", key: "lark:oc_group:root:om_msg", chat: "lark:oc_group", platform: lark, independent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			platform := tc.platform
			if platform == nil {
				platform = p
			}
			chat, independent := platform.ScheduledSessionGroup(tc.key)
			if chat != tc.chat || independent != tc.independent {
				t.Fatalf("classify %q = (%q, %t); want (%q, %t)", tc.key, chat, independent, tc.chat, tc.independent)
			}
		})
	}
}
