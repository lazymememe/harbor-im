package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"time"

	"harbor-im/internal/client"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() (err error) {
	base := flag.String("url", "http://127.0.0.1:18080", "API URL")
	other := flag.String("peer-url", "http://127.0.0.1:18081", "second API URL")
	killPeer := flag.Bool("kill-peer", false, "SIGKILL the local compose api2 during demo; use scripts/test-node-failure.sh")
	flag.Parse()
	prefix := fmt.Sprintf("d_%x", time.Now().UnixNano())
	a, b := client.New(*base), client.New(*other)
	if err := a.Register(prefix + "a"); err != nil {
		return err
	}
	if err := b.Register(prefix + "b"); err != nil {
		return err
	}
	if _, err := a.Do("POST", "/v1/auth/logout", nil); err != nil {
		return err
	}
	if err := a.Login(prefix+"a", "cli"); err != nil {
		return err
	}
	fmt.Println("1. 两位用户注册并登录成功")
	if _, err := a.Do("POST", "/v1/friend-requests", client.M{"user_id": b.UserID}); err != nil {
		return err
	}
	if _, err := b.Do("POST", fmt.Sprintf("/v1/friend-requests/%d/response", a.UserID), client.M{"decision": "accept"}); err != nil {
		return err
	}
	cid, e := client.ResponseID(a.Do("POST", "/v1/conversations/direct", client.M{"user_id": b.UserID}))
	if e != nil {
		return e
	}
	path := fmt.Sprintf("/v1/conversations/%d", cid)
	wa, e := a.WS(0)
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, wa.Close()) }()
	wb, e := b.WS(0)
	if e != nil {
		return e
	}
	defer func() {
		if wb != nil {
			err = errors.Join(err, wb.Close())
		}
	}()
	fmt.Println("2. 好友关系、私聊会话、两个实例的 WebSocket 已建立")
	if err := wa.WriteJSON(client.M{
		"v":          1,
		"op":         "message.send",
		"request_id": "send-1",
		"data":       client.M{"conversation_id": cid, "client_msg_id": "demo-1", "kind": "text", "text": "hello from CLI"},
	}); err != nil {
		return err
	}
	ack, e := client.Read(wa, func(f client.Frame) bool { return f.RequestID == "send-1" })
	if e != nil {
		return e
	}
	if e = ack.AckError(); e != nil {
		return e
	}
	sent, e := client.MessageACK(ack.Data)
	if e != nil {
		return e
	}
	event, e := client.Read(wb, client.EventKind("message.created"))
	if e != nil {
		return e
	}
	cursor := *event.EventID
	if _, err := b.Do("POST", path+"/delivered", client.M{"seq": sent.Seq}); err != nil {
		return err
	}
	if _, err := b.Do("POST", path+"/read", client.M{"seq": sent.Seq}); err != nil {
		return err
	}
	fmt.Println("3. 消息持久化 ACK、跨节点事件、设备送达及用户已读成功")
	b2 := client.New(*base)
	if err := b2.Login(prefix+"b", "second-device"); err != nil {
		return err
	}
	w2, e := b2.WS(cursor)
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, w2.Close()) }()
	_, e = client.Read(w2, client.EventKind("receipt.changed"))
	if e != nil {
		return e
	}
	fmt.Println("4. 第二设备恢复已读状态成功")
	if *killPeer {
		if err := exec.Command("docker", "compose", "kill", "-s", "SIGKILL", "api2").Run(); err != nil {
			return err
		}
		if err := wb.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		for {
			_, _, err := wb.ReadMessage()
			if err != nil {
				break
			}
		}
		b.Base = a.Base
		fmt.Println("4b. 已 SIGKILL api2；原连接中断，后续转到 api1")
	}
	if err := wb.Close(); err != nil {
		return err
	}
	wb = nil
	if _, err := a.Do("POST", path+"/messages", client.M{"client_msg_id": "demo-offline", "kind": "text", "text": "sent while disconnected"}); err != nil {
		return err
	}
	if _, err := a.Do("POST", path+"/messages/2/recall", nil); err != nil {
		return err
	}
	raw, e := b.Do("GET", fmt.Sprintf("/v1/sync/events?after=%d", cursor), nil)
	if e != nil {
		return e
	}
	var delta struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := client.Decode(raw, "sync.data", &delta, "events"); err != nil {
		return err
	}
	found := false
	for i, v := range delta.Events {
		var ev client.Event
		if err := client.Decode(v, fmt.Sprintf("sync.data.events[%d]", i), &ev, "kind"); err != nil {
			return err
		}
		if ev.Kind == "message.recalled" {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("recall missing from sync")
	}
	wb, e = b.WS(cursor)
	if e != nil {
		return e
	}

	_, e = client.Read(wb, client.EventKind("message.recalled"))
	if e != nil {
		return e
	}
	fmt.Println("5. 断线增量补拉与撤回事件恢复成功")
	gid, e := client.ResponseID(a.Do("POST", "/v1/groups", client.M{"name": "CLI demo group"}))
	if e != nil {
		return e
	}
	if _, err := a.Do("POST", fmt.Sprintf("/v1/groups/%d/invitations", gid), client.M{"user_id": b.UserID}); err != nil {
		return err
	}
	gp := fmt.Sprintf("/v1/conversations/%d", gid)
	if _, err := a.Do("POST", gp+"/messages", client.M{"client_msg_id": "group-1", "kind": "text", "text": "group hello", "mention_all": true}); err != nil {
		return err
	}
	if _, err := b.Do("POST", gp+"/read", client.M{"seq": 1}); err != nil {
		return err
	}
	raw, e = a.Do("GET", gp+"/messages/1/receipts", nil)
	if e != nil {
		return e
	}
	var receipts struct {
		ReadCount int64 `json:"read_count"`
	}
	if err := client.Decode(raw, "receipts.data", &receipts, "read_count"); err != nil {
		return err
	}
	if receipts.ReadCount != 1 {
		return fmt.Errorf("group read count mismatch")
	}
	fmt.Println("6. 群创建、邀请、@全体、群消息及已读人数验证成功")
	fmt.Printf("演示完成。单聊 ID=%d，群 ID=%d；演示数据保留供检查。\n", cid, gid)
	return nil
}
