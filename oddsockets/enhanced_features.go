package oddsockets

import (
	"fmt"
	"time"
)

// EnhancedFeatures provides 67 new Slack-like events for OddSockets
type EnhancedFeatures struct {
	client *Client
}

// NewEnhancedFeatures creates a new EnhancedFeatures instance
func NewEnhancedFeatures(client *Client) *EnhancedFeatures {
	return &EnhancedFeatures{
		client: client,
	}
}

// ==================== THREAD EVENTS ====================

// ThreadReplyParams parameters for thread reply
type ThreadReplyParams struct {
	Channel         string `json:"channel"`
	ParentMessageID string `json:"parentMessageId"`
	Message         string `json:"message"`
	UserID          string `json:"userId"`
	UserName        string `json:"userName"`
}

// ThreadReply replies to a message in a thread
func (e *EnhancedFeatures) ThreadReply(params ThreadReplyParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("thread_reply_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "thread_reply" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("thread_reply", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for thread reply response")
	}
}

// GetThread retrieves a thread with all replies
func (e *EnhancedFeatures) GetThread(threadID string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("thread_data", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_thread" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_thread", map[string]interface{}{"threadId": threadID})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for thread data")
	}
}

// SubscribeThread subscribes to thread updates
func (e *EnhancedFeatures) SubscribeThread(threadID, userID string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("thread_subscribed", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "subscribe_thread" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("subscribe_thread", map[string]interface{}{
		"threadId": threadID,
		"userId":   userID,
	})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for thread subscription")
	}
}

// MarkThreadRead marks a thread as read
func (e *EnhancedFeatures) MarkThreadRead(threadID, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("mark_thread_read", map[string]interface{}{
		"threadId": threadID,
		"userId":   userID,
	})
	return nil
}

// FollowThread follows a thread
func (e *EnhancedFeatures) FollowThread(threadID, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("follow_thread", map[string]interface{}{
		"threadId": threadID,
		"userId":   userID,
	})
	return nil
}

// UnfollowThread unfollows a thread
func (e *EnhancedFeatures) UnfollowThread(threadID, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("unfollow_thread", map[string]interface{}{
		"threadId": threadID,
		"userId":   userID,
	})
	return nil
}

// ==================== REACTION EVENTS ====================

// ReactionParams parameters for reactions
type ReactionParams struct {
	MessageID string `json:"messageId"`
	Channel   string `json:"channel"`
	Emoji     string `json:"emoji"`
	UserID    string `json:"userId"`
	UserName  string `json:"userName,omitempty"`
}

// AddReaction adds a reaction to a message
func (e *EnhancedFeatures) AddReaction(params ReactionParams) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("add_reaction", params)
	return nil
}

// RemoveReaction removes a reaction from a message
func (e *EnhancedFeatures) RemoveReaction(params ReactionParams) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("remove_reaction", params)
	return nil
}

// GetReactions gets all reactions for a message
func (e *EnhancedFeatures) GetReactions(messageID string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("message_reactions", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_reactions" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_reactions", map[string]interface{}{"messageId": messageID})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for reactions")
	}
}

// ==================== READ RECEIPT EVENTS ====================

// ReadReceiptParams parameters for read receipts
type ReadReceiptParams struct {
	MessageID string `json:"messageId"`
	Channel   string `json:"channel"`
	UserID    string `json:"userId"`
	UserName  string `json:"userName"`
}

// MarkRead marks a message as read
func (e *EnhancedFeatures) MarkRead(params ReadReceiptParams) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("mark_read", params)
	return nil
}

// GetUnreadCounts gets unread counts for channels
func (e *EnhancedFeatures) GetUnreadCounts(userID string, channels []string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("unread_counts", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_unread_counts" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_unread_counts", map[string]interface{}{
		"userId":   userID,
		"channels": channels,
	})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for unread counts")
	}
}

// MarkAllRead marks all messages in a channel as read
func (e *EnhancedFeatures) MarkAllRead(channel, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("mark_all_read", map[string]interface{}{
		"channel": channel,
		"userId":  userID,
	})
	return nil
}

// ==================== CHANNEL EVENTS ====================

// CreateChannelParams parameters for creating a channel
type CreateChannelParams struct {
	Name          string                   `json:"name"`
	Type          string                   `json:"type"`
	Description   string                   `json:"description"`
	Topic         string                   `json:"topic"`
	CreatedBy     string                   `json:"createdBy"`
	CreatedByName string                   `json:"createdByName"`
	Members       []map[string]interface{} `json:"members,omitempty"`
}

// CreateChannel creates a new channel
func (e *EnhancedFeatures) CreateChannel(params CreateChannelParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("channel_create_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "create_channel" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("create_channel", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for channel creation")
	}
}

// UpdateChannel updates channel details
func (e *EnhancedFeatures) UpdateChannel(channelID string, updates map[string]interface{}, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("update_channel", map[string]interface{}{
		"channelId": channelID,
		"updates":   updates,
		"userId":    userID,
	})
	return nil
}

// ArchiveChannel archives a channel
func (e *EnhancedFeatures) ArchiveChannel(channelID, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("archive_channel", map[string]interface{}{
		"channelId": channelID,
		"userId":    userID,
	})
	return nil
}

// InviteToChannel invites a user to a channel
func (e *EnhancedFeatures) InviteToChannel(channelID, invitedUserID, invitedUserName, invitedBy string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("invite_to_channel", map[string]interface{}{
		"channelId":        channelID,
		"invitedUserId":    invitedUserID,
		"invitedUserName":  invitedUserName,
		"invitedBy":        invitedBy,
	})
	return nil
}

// RemoveFromChannel removes a user from a channel
func (e *EnhancedFeatures) RemoveFromChannel(channelID, removedUserID, removedBy string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("remove_from_channel", map[string]interface{}{
		"channelId":      channelID,
		"removedUserId":  removedUserID,
		"removedBy":      removedBy,
	})
	return nil
}

// JoinChannel joins a public channel
func (e *EnhancedFeatures) JoinChannel(channelID, userID, userName string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("join_channel", map[string]interface{}{
		"channelId": channelID,
		"userId":    userID,
		"userName":  userName,
	})
	return nil
}

// LeaveChannel leaves a channel
func (e *EnhancedFeatures) LeaveChannel(channelID, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("leave_channel", map[string]interface{}{
		"channelId": channelID,
		"userId":    userID,
	})
	return nil
}

// GetChannelMembers gets channel members
func (e *EnhancedFeatures) GetChannelMembers(channelID string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("channel_members", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_channel_members" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_channel_members", map[string]interface{}{"channelId": channelID})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for channel members")
	}
}

// ==================== DIRECT MESSAGE EVENTS ====================

// CreateDMParams parameters for creating a DM
type CreateDMParams struct {
	UserIDs   []string `json:"userIds"`
	Type      string   `json:"type,omitempty"`
	GroupName string   `json:"groupName,omitempty"`
}

// CreateDM creates or gets a DM conversation
func (e *EnhancedFeatures) CreateDM(params CreateDMParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("dm_create_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "create_dm" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("create_dm", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for DM creation")
	}
}

// SendDM sends a direct message
func (e *EnhancedFeatures) SendDM(conversationID, message, userID, userName string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("send_dm", map[string]interface{}{
		"conversationId": conversationID,
		"message":        message,
		"userId":         userID,
		"userName":       userName,
	})
	return nil
}

// GetDMConversations gets user's DM conversations
func (e *EnhancedFeatures) GetDMConversations(userID string, includeArchived bool) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("dm_conversations", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_dm_conversations" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_dm_conversations", map[string]interface{}{
		"userId":          userID,
		"includeArchived": includeArchived,
	})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for DM conversations")
	}
}

// ==================== NOTIFICATION EVENTS ====================

// SubscribeNotifications subscribes to user notifications
func (e *EnhancedFeatures) SubscribeNotifications(userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("subscribe_notifications", map[string]interface{}{"userId": userID})
	return nil
}

// MarkNotificationRead marks a notification as read
func (e *EnhancedFeatures) MarkNotificationRead(notificationID, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("mark_notification_read", map[string]interface{}{
		"notificationId": notificationID,
		"userId":         userID,
	})
	return nil
}

// MarkAllNotificationsRead marks all notifications as read
func (e *EnhancedFeatures) MarkAllNotificationsRead(userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("mark_all_notifications_read", map[string]interface{}{"userId": userID})
	return nil
}

// ClearNotifications clears all notifications
func (e *EnhancedFeatures) ClearNotifications(userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("clear_notifications", map[string]interface{}{"userId": userID})
	return nil
}

// GetNotificationsParams parameters for getting notifications
type GetNotificationsParams struct {
	UserID string `json:"userId"`
	Limit  int    `json:"limit,omitempty"`
	Status string `json:"status,omitempty"`
}

// GetNotifications gets user notifications
func (e *EnhancedFeatures) GetNotifications(params GetNotificationsParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("notifications_data", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_notifications" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_notifications", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for notifications")
	}
}

// ==================== PRESENCE EVENTS ====================

// SetStatus sets user status
func (e *EnhancedFeatures) SetStatus(userID, status string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("set_status", map[string]interface{}{
		"userId": userID,
		"status": status,
	})
	return nil
}

// SetCustomStatusParams parameters for custom status
type SetCustomStatusParams struct {
	UserID    string `json:"userId"`
	Emoji     string `json:"emoji"`
	Text      string `json:"text"`
	ExpiresAt string `json:"expiresAt,omitempty"`
}

// SetCustomStatus sets custom status
func (e *EnhancedFeatures) SetCustomStatus(params SetCustomStatusParams) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("set_custom_status", params)
	return nil
}

// ClearCustomStatus clears custom status
func (e *EnhancedFeatures) ClearCustomStatus(userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("clear_custom_status", map[string]interface{}{"userId": userID})
	return nil
}

// SetDND enables Do Not Disturb
func (e *EnhancedFeatures) SetDND(userID, until string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	payload := map[string]interface{}{"userId": userID}
	if until != "" {
		payload["until"] = until
	}

	e.client.getSocket().Emit("set_dnd", payload)
	return nil
}

// ClearDND disables Do Not Disturb
func (e *EnhancedFeatures) ClearDND(userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("clear_dnd", map[string]interface{}{"userId": userID})
	return nil
}

// StartTyping starts typing indicator
func (e *EnhancedFeatures) StartTyping(userID, channel string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("start_typing", map[string]interface{}{
		"userId":  userID,
		"channel": channel,
	})
	return nil
}

// StopTyping stops typing indicator
func (e *EnhancedFeatures) StopTyping(userID, channel string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("stop_typing", map[string]interface{}{
		"userId":  userID,
		"channel": channel,
	})
	return nil
}

// GetUserPresence gets user presence information
func (e *EnhancedFeatures) GetUserPresence(userIDs []string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("user_presence_data", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_user_presence" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_user_presence", map[string]interface{}{"userIds": userIDs})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for user presence")
	}
}

// ==================== MESSAGE EDITING EVENTS ====================

// EditMessage edits a message
func (e *EnhancedFeatures) EditMessage(messageID, channel, newContent, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("edit_message", map[string]interface{}{
		"messageId":  messageID,
		"channel":    channel,
		"newContent": newContent,
		"userId":     userID,
	})
	return nil
}

// DeleteMessage deletes a message
func (e *EnhancedFeatures) DeleteMessage(messageID, channel, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("delete_message", map[string]interface{}{
		"messageId": messageID,
		"channel":   channel,
		"userId":    userID,
	})
	return nil
}

// PinMessage pins a message to a channel
func (e *EnhancedFeatures) PinMessage(messageID, channel, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("pin_message", map[string]interface{}{
		"messageId": messageID,
		"channel":   channel,
		"userId":    userID,
	})
	return nil
}

// UnpinMessage unpins a message from a channel
func (e *EnhancedFeatures) UnpinMessage(messageID, channel, userID string) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("unpin_message", map[string]interface{}{
		"messageId": messageID,
		"channel":   channel,
		"userId":    userID,
	})
	return nil
}

// GetPinnedMessages gets pinned messages in a channel
func (e *EnhancedFeatures) GetPinnedMessages(channel string) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("pinned_messages", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "get_pinned_messages" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("get_pinned_messages", map[string]interface{}{"channel": channel})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for pinned messages")
	}
}

// ==================== SEARCH EVENTS ====================

// SearchMessagesParams parameters for searching messages
type SearchMessagesParams struct {
	Query  string `json:"query"`
	UserID string `json:"userId"`
	Limit  int    `json:"limit,omitempty"`
}

// SearchMessages searches messages across all channels
func (e *EnhancedFeatures) SearchMessages(params SearchMessagesParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("search_results", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "search_messages" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("search_messages", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for search results")
	}
}

// FilterMessages filters messages by criteria
func (e *EnhancedFeatures) FilterMessages(filters map[string]interface{}) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("filter_results", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "filter_messages" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("filter_messages", filters)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for filter results")
	}
}

// SearchInChannelParams parameters for searching in a channel
type SearchInChannelParams struct {
	Channel string `json:"channel"`
	Query   string `json:"query"`
	Limit   int    `json:"limit,omitempty"`
}

// SearchInChannel searches within a specific channel
func (e *EnhancedFeatures) SearchInChannel(params SearchInChannelParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("channel_search_results", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "search_in_channel" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("search_in_channel", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for channel search results")
	}
}

// SearchByUserParams parameters for searching by user
type SearchByUserParams struct {
	UserID string `json:"userId"`
	Query  string `json:"query,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

// SearchByUser searches messages by user
func (e *EnhancedFeatures) SearchByUser(params SearchByUserParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("user_search_results", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "search_by_user" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("search_by_user", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for user search results")
	}
}

// ==================== CHALLENGE / LEADERBOARD / ACHIEVEMENT EVENTS ====================

// CreateChallengeParams parameters for creating a challenge.
// {challengeId, metric, ranked?, channel?, resultWebhookUrl?, standingsUrl?}
type CreateChallengeParams struct {
	ChallengeID      string `json:"challengeId"`
	Metric           string `json:"metric"`
	Ranked           bool   `json:"ranked,omitempty"`
	Channel          string `json:"channel,omitempty"`
	ResultWebhookURL string `json:"resultWebhookUrl,omitempty"`
	StandingsURL     string `json:"standingsUrl,omitempty"`
}

// CreateChallenge creates a challenge and waits for the server ack.
func (e *EnhancedFeatures) CreateChallenge(params CreateChallengeParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_create_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_create" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_create", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge creation")
	}
}

// ReportProgressParams parameters for reporting challenge progress.
// {challengeId, value, metric?, eventId?, cohort?, platform?, channel?}
type ReportProgressParams struct {
	ChallengeID string      `json:"challengeId"`
	Value       interface{} `json:"value"`
	Metric      string      `json:"metric,omitempty"`
	EventID     string      `json:"eventId,omitempty"`
	Cohort      string      `json:"cohort,omitempty"`
	Platform    string      `json:"platform,omitempty"`
	Channel     string      `json:"channel,omitempty"`
}

// ReportProgress reports challenge progress (fire-and-forget, no ack).
func (e *EnhancedFeatures) ReportProgress(params ReportProgressParams) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("challenge_progress", params)
	return nil
}

// CompleteChallengeParams parameters for completing a challenge.
// {challengeId, outcome, eventId?, reward?} outcome in {completed,failed,expired,conceded,tied}
type CompleteChallengeParams struct {
	ChallengeID string      `json:"challengeId"`
	Outcome     string      `json:"outcome"`
	EventID     string      `json:"eventId,omitempty"`
	Reward      interface{} `json:"reward,omitempty"`
}

// CompleteChallenge completes a challenge and waits for the server ack.
func (e *EnhancedFeatures) CompleteChallenge(params CompleteChallengeParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_complete_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_complete" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_complete", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge completion")
	}
}

// UnlockAchievementParams parameters for unlocking/progressing an achievement.
// {achievementId, name?, tier?, percentComplete?, challengeId?, channel?}
// percentComplete <100 -> achievement_progress, >=100 or omit -> achievement_unlock.
type UnlockAchievementParams struct {
	AchievementID   string      `json:"achievementId"`
	Name            string      `json:"name,omitempty"`
	Tier            string      `json:"tier,omitempty"`
	PercentComplete interface{} `json:"percentComplete,omitempty"`
	ChallengeID     string      `json:"challengeId,omitempty"`
	Channel         string      `json:"channel,omitempty"`
}

// UnlockAchievement unlocks or progresses an achievement (fire-and-forget, no ack).
func (e *EnhancedFeatures) UnlockAchievement(params UnlockAchievementParams) error {
	if !e.client.IsConnected() {
		return fmt.Errorf("not connected to OddSockets")
	}

	e.client.getSocket().Emit("achievement_unlock", params)
	return nil
}

// GetStandingsParams parameters for querying challenge standings.
// {challengeId, limit?=20, offset?=0}
type GetStandingsParams struct {
	ChallengeID string `json:"challengeId"`
	Limit       int    `json:"limit,omitempty"`
	Offset      int    `json:"offset,omitempty"`
}

// GetStandings queries challenge standings and waits for the server ack.
// Response: {challengeId, metric, standings:[{identity,value,rank,cohort,platform}], yourRank}
func (e *EnhancedFeatures) GetStandings(params GetStandingsParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_standings_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_standings" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_standings", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge standings")
	}
}

// GetAchievementsParams parameters for querying achievements.
// {achievementId?}
type GetAchievementsParams struct {
	AchievementID string `json:"achievementId,omitempty"`
}

// GetAchievements queries achievement state and waits for the server ack.
// Response: {achievements:[...]}
func (e *EnhancedFeatures) GetAchievements(params GetAchievementsParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("achievement_state", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "achievement_query" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("achievement_query", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for achievements")
	}
}

// SendChallengeInviteParams parameters for sending a challenge invite.
// {toUserId, type?='match', payload?<=8KB, ttl?=300, channel?, inviteId?}
type SendChallengeInviteParams struct {
	ToUserID string      `json:"toUserId"`
	Type     string      `json:"type,omitempty"`
	Payload  interface{} `json:"payload,omitempty"`
	TTL      int         `json:"ttl,omitempty"`
	Channel  string      `json:"channel,omitempty"`
	InviteID string      `json:"inviteId,omitempty"`
}

// SendChallengeInvite sends a challenge invite and waits for the server ack.
// Response: {inviteId, toUserId, type, status:'pending', expiresAt}
func (e *EnhancedFeatures) SendChallengeInvite(params SendChallengeInviteParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_invite_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_invite" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_invite", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge invite")
	}
}

// ReplyChallengeInviteParams parameters for replying to a challenge invite.
// {inviteId, accept:bool, reason?}
type ReplyChallengeInviteParams struct {
	InviteID string `json:"inviteId"`
	Accept   bool   `json:"accept"`
	Reason   string `json:"reason,omitempty"`
}

// ReplyChallengeInvite replies to a challenge invite and waits for the server ack.
// Response: {inviteId, accept, type, payload, channel}
func (e *EnhancedFeatures) ReplyChallengeInvite(params ReplyChallengeInviteParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_reply_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_reply" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_reply", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge reply")
	}
}

// CancelChallengeInviteParams parameters for cancelling a challenge invite.
// {inviteId}
type CancelChallengeInviteParams struct {
	InviteID string `json:"inviteId"`
}

// CancelChallengeInvite cancels a challenge invite and waits for the server ack.
// Response: {inviteId}
func (e *EnhancedFeatures) CancelChallengeInvite(params CancelChallengeInviteParams) (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_invite_cancel_success", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_invite_cancel" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_invite_cancel", params)

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge invite cancel")
	}
}

// GetChallengeInvites queries pending challenge invites and waits for the server ack.
// Emits with an empty object. Response: {invites:[...]}
func (e *EnhancedFeatures) GetChallengeInvites() (map[string]interface{}, error) {
	if !e.client.IsConnected() {
		return nil, fmt.Errorf("not connected to OddSockets")
	}

	result := make(chan map[string]interface{}, 1)
	errChan := make(chan error, 1)

	e.client.getSocket().Once("challenge_invites", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			result <- m
		}
	})

	e.client.getSocket().Once("error", func(data interface{}) {
		if m, ok := data.(map[string]interface{}); ok {
			if event, ok := m["event"].(string); ok && event == "challenge_invites_query" {
				errChan <- fmt.Errorf("%v", m["message"])
			}
		}
	})

	e.client.getSocket().Emit("challenge_invites_query", map[string]interface{}{})

	select {
	case res := <-result:
		return res, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("timeout waiting for challenge invites")
	}
}
