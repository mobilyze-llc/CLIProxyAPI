//go:build unix

package t3failover

import (
	"strconv"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/sirupsen/logrus"
)

func (s *session) requestSteering() {
	select {
	case s.steering <- struct{}{}:
	default:
	}
}

func (s *session) steer() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.steering:
			if s.updateSettings() == ErrAuthBlocked {
				logrus.WithFields(logrus.Fields{"host": s.Name, "reason": "settings_write_denied"}).Error("steering disabled")
				s.record(s.Name, "steering_denied")
				return
			}
		}
	}
}

func (s *session) updateSettings() error {
	accounts := s.providers(s.ctx)
	ready := s.readiness(s.ctx)
	if accounts == nil || ready == nil {
		return nil
	}
	var primary, secondary string
	var best, next quota
	configured := map[string]bool{}
	for _, a := range s.Accounts {
		configured[a.InstanceID] = true
		if !ready[a.Email] || !accounts[a.InstanceID].ready() {
			continue
		}
		q := s.pool.check(s.ctx, a.Email, "gemini", s.now)
		if q.betterThan(best) {
			secondary, next = primary, best
			primary, best = a.InstanceID, q
		} else if q.betterThan(next) {
			secondary, next = a.InstanceID, q
		}
	}
	if primary == "" {
		return nil
	}
	if secondary == "" {
		secondary = primary
	}
	var settings map[string]json.RawMessage
	if err := s.call(s.ctx, "server.getSettings", struct{}{}, &settings); err != nil {
		return err
	}
	req := ojson.NewDocString("{}")
	for field, target := range map[string]string{"defaultModelSelection": primary, "fallbackModelSelection": secondary} {
		raw := settings[field]
		id := ojson.GetBytes(raw, "instanceId").Str
		if configured[id] && id != target {
			path := "patch." + field
			if req.SetRawBytes(path, raw) != nil || req.Set(path+".instanceId", target) != nil {
				return errRPC
			}
		}
	}
	if err := patchFavorites(req, settings["favorites"], configured, primary); err != nil {
		return err
	}
	if !req.Get("patch").Exists() {
		return nil
	}
	return s.call(s.ctx, "server.updateSettings", json.RawMessage(req.Bytes()), nil)
}

func patchFavorites(req *ojson.Doc, raw json.RawMessage, configured map[string]bool, primary string) error {
	favorites := ojson.ParseBytes(raw)
	if !favorites.IsArray() {
		return nil
	}
	seen := map[string]bool{}
	index := 0
	for favorite := range favorites.Values() {
		id := favorite.Get("provider").Str
		if !configured[id] {
			index++
			continue
		}
		model := favorite.Get("model").Str
		if seen[model] || id != primary {
			if !req.Get("patch.favorites").Exists() {
				if err := req.SetRawBytes("patch.favorites", raw); err != nil {
					return err
				}
			}
			path := "patch.favorites." + strconv.Itoa(index)
			if seen[model] {
				if err := req.Delete(path); err != nil {
					return err
				}
				continue
			}
			if err := req.Set(path+".provider", primary); err != nil {
				return err
			}
		}
		seen[model] = true
		index++
	}
	return nil
}
