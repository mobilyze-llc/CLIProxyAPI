package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestStoresSaveUsesExactIDWhenFileNameEmpty(t *testing.T) {
	const bareID = "350086000118450207"
	const otherFileName = bareID + ".json"
	const otherAccount = `{"type":"xiaoyiwork","uid":"other","access_token":"other-tok"}`

	t.Run("git", func(t *testing.T) {
		root := t.TempDir()
		remoteDir := setupGitRemoteRepository(t, root, "master", testBranchSpec{name: "master", contents: "init\n"})
		gitStore := NewGitTokenStore(remoteDir, "", "", "")
		authDir := filepath.Join(root, "workspace", "auths")
		gitStore.SetBaseDir(authDir)
		if errEnsure := gitStore.EnsureRepository(); errEnsure != nil {
			t.Fatalf("EnsureRepository: %v", errEnsure)
		}
		otherPath := filepath.Join(authDir, otherFileName)
		if errWrite := os.WriteFile(otherPath, []byte(otherAccount), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}

		record := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "tok-git"},
		}
		savedPath, errSave := gitStore.Save(context.Background(), record)
		if errSave != nil {
			t.Fatalf("GitTokenStore.Save error: %v", errSave)
		}
		wantPath := filepath.Join(authDir, bareID)
		if savedPath != wantPath {
			t.Fatalf("GitTokenStore.Save path = %q, want %q", savedPath, wantPath)
		}
		if record.FileName != bareID {
			t.Fatalf("record.FileName = %q, want %q", record.FileName, bareID)
		}
		if raw, errRead := os.ReadFile(otherPath); errRead != nil || string(raw) != otherAccount {
			t.Fatalf("other account file = %q, %v, want unchanged", raw, errRead)
		}
	})

	t.Run("postgres", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		rows := map[string]string{otherFileName: otherAccount}
		pgStore := &PostgresStore{
			authDir: authDir,
			cfg:     PostgresStoreConfig{AuthTable: "auth_tokens"},
			persistAuthFn: func(_ context.Context, relID string, data []byte) error {
				rows[relID] = string(data)
				return nil
			},
		}
		record := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "tok-pg"},
		}
		savedPath, errSave := pgStore.Save(context.Background(), record)
		if errSave != nil {
			t.Fatalf("PostgresStore.Save error: %v", errSave)
		}
		wantPath := filepath.Join(authDir, bareID)
		if savedPath != wantPath {
			t.Fatalf("PostgresStore.Save path = %q, want %q", savedPath, wantPath)
		}
		if record.FileName != bareID {
			t.Fatalf("record.FileName = %q, want %q", record.FileName, bareID)
		}
		if _, exists := rows[bareID]; !exists {
			t.Fatalf("row %q missing, rows=%v", bareID, rows)
		}
		if rows[otherFileName] != otherAccount {
			t.Fatalf("other account row = %q, want unchanged", rows[otherFileName])
		}
	})

	t.Run("object", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		objects := map[string]string{"auths/" + otherFileName: otherAccount}
		objStore := &ObjectTokenStore{
			authDir: authDir,
			cfg:     ObjectStoreConfig{Bucket: "bucket"},
			putObjectFn: func(_ context.Context, key string, data []byte, _ string) error {
				objects[key] = string(data)
				return nil
			},
		}
		record := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "tok-obj"},
		}
		savedPath, errSave := objStore.Save(context.Background(), record)
		if errSave != nil {
			t.Fatalf("ObjectTokenStore.Save error: %v", errSave)
		}
		wantPath := filepath.Join(authDir, bareID)
		if savedPath != wantPath {
			t.Fatalf("ObjectTokenStore.Save path = %q, want %q", savedPath, wantPath)
		}
		if record.FileName != bareID {
			t.Fatalf("record.FileName = %q, want %q", record.FileName, bareID)
		}
		if _, exists := objects["auths/"+bareID]; !exists {
			t.Fatalf("object %q missing, objects=%v", "auths/"+bareID, objects)
		}
		if objects["auths/"+otherFileName] != otherAccount {
			t.Fatalf("other account object = %q, want unchanged", objects["auths/"+otherFileName])
		}
	})
}

func TestStoresKeepExtensionlessCredentialsAndDeleteExactNames(t *testing.T) {
	const bareID = "123"
	const jsonID = "123.json"
	const otherAccount = `{"type":"xiaoyiwork","access_token":"other"}`

	t.Run("git", func(t *testing.T) {
		root := t.TempDir()
		remoteDir := setupGitRemoteRepository(t, root, "master", testBranchSpec{name: "master", contents: "init\n"})
		gitStore := NewGitTokenStore(remoteDir, "", "", "")
		authDir := filepath.Join(root, "workspace", "auths")
		gitStore.SetBaseDir(authDir)
		if errEnsure := gitStore.EnsureRepository(); errEnsure != nil {
			t.Fatalf("EnsureRepository: %v", errEnsure)
		}
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}

		// 1. An explicit .json save leaves another account's extensionless file in place.
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(otherAccount), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		rec := &cliproxyauth.Auth{
			ID:       bareID,
			FileName: jsonID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
		}
		if savedPath, errSave := gitStore.Save(context.Background(), rec); errSave != nil || savedPath != filepath.Join(authDir, jsonID) {
			t.Fatalf("Save = (%q, %v), want %q", savedPath, errSave, filepath.Join(authDir, jsonID))
		}
		if raw, errRead := os.ReadFile(legacyPath); errRead != nil || string(raw) != otherAccount {
			t.Fatalf("extensionless file = %q, %v, want unchanged", raw, errRead)
		}

		// 2. Delete(bareID) and its retry remove only bareID.
		for attempt := range 2 {
			if errDel := gitStore.Delete(context.Background(), bareID); errDel != nil {
				t.Fatalf("Delete(bareID) attempt %d error = %v", attempt, errDel)
			}
			if _, errStat := os.Stat(legacyPath); !os.IsNotExist(errStat) {
				t.Fatalf("extensionless file should be deleted, stat err=%v", errStat)
			}
			if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
				t.Fatalf("attempt %d: json file must remain intact: %v", attempt, errStat)
			}
		}

		// 3. Absolute bare ID Save + Delete symmetry.
		absBareID := filepath.Join(authDir, "abs-123")
		absRec := &cliproxyauth.Auth{
			ID:       absBareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "abs"},
		}
		savedAbs, errSaveAbs := gitStore.Save(context.Background(), absRec)
		if errSaveAbs != nil || savedAbs != absBareID {
			t.Fatalf("Save(abs) = (%q, %v), want %q", savedAbs, errSaveAbs, absBareID)
		}
		if errDelAbs := gitStore.Delete(context.Background(), absRec.ID); errDelAbs != nil {
			t.Fatalf("Delete(abs) error = %v", errDelAbs)
		}
		if _, errStat := os.Stat(absBareID); !os.IsNotExist(errStat) {
			t.Fatalf("absolute file should be deleted, stat err=%v", errStat)
		}
	})

	t.Run("postgres", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		rows := map[string]string{
			bareID:        otherAccount,
			"db-only-456": otherAccount,
		}
		pgStore := &PostgresStore{
			authDir: authDir,
			cfg:     PostgresStoreConfig{AuthTable: "auth_tokens"},
			persistAuthFn: func(_ context.Context, relID string, data []byte) error {
				rows[relID] = string(data)
				return nil
			},
			deleteAuthFn: func(_ context.Context, relID string) (int64, error) {
				if _, ok := rows[relID]; ok {
					delete(rows, relID)
					return 1, nil
				}
				return 0, nil
			},
		}

		// 1. An explicit .json save leaves another account's local file and row in place.
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(otherAccount), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		rec := &cliproxyauth.Auth{
			ID:       bareID,
			FileName: jsonID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
		}
		if _, errSave := pgStore.Save(context.Background(), rec); errSave != nil {
			t.Fatalf("PostgresStore.Save error: %v", errSave)
		}
		if rows[bareID] != otherAccount {
			t.Fatalf("extensionless DB row %q = %q, want unchanged", bareID, rows[bareID])
		}
		if _, exists := rows[jsonID]; !exists {
			t.Fatalf("DB row %q missing, rows=%v", jsonID, rows)
		}
		if raw, errRead := os.ReadFile(legacyPath); errRead != nil || string(raw) != otherAccount {
			t.Fatalf("extensionless local file = %q, %v, want unchanged", raw, errRead)
		}

		// 2. Delete(bareID) and its retry remove only bareID.
		for attempt := range 2 {
			if errDel := pgStore.Delete(context.Background(), bareID); errDel != nil {
				t.Fatalf("Delete(bareID) attempt %d error = %v", attempt, errDel)
			}
			if _, exists := rows[bareID]; exists {
				t.Fatalf("extensionless DB row %q should be deleted, rows=%v", bareID, rows)
			}
			if _, exists := rows[jsonID]; !exists {
				t.Fatalf("attempt %d: DB row %q must remain intact, rows=%v", attempt, jsonID, rows)
			}
			if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
				t.Fatalf("attempt %d: local json file must remain intact: %v", attempt, errStat)
			}
		}

		// 3. Absolute bare ID Save + Delete symmetry.
		absBareID := filepath.Join(authDir, "abs-123")
		absRec := &cliproxyauth.Auth{
			ID:       absBareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "abs"},
		}
		savedAbs, errSaveAbs := pgStore.Save(context.Background(), absRec)
		if errSaveAbs != nil || savedAbs != absBareID {
			t.Fatalf("Save(abs) = (%q, %v), want %q", savedAbs, errSaveAbs, absBareID)
		}
		if errDelAbs := pgStore.Delete(context.Background(), absRec.ID); errDelAbs != nil {
			t.Fatalf("Delete(abs) error = %v", errDelAbs)
		}
		if _, exists := rows["abs-123"]; exists {
			t.Fatalf("abs-123 DB row should be deleted, rows=%v", rows)
		}
		if _, errStat := os.Stat(absBareID); !os.IsNotExist(errStat) {
			t.Fatalf("abs-123 local file should be deleted, stat err=%v", errStat)
		}

		// 4. A DB-only extensionless row survives an explicit .json save.
		dbOnlyRec := &cliproxyauth.Auth{
			ID:       "db-only-456",
			FileName: "db-only-456.json",
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new-db-only"},
		}
		if _, errSaveDBOnly := pgStore.Save(context.Background(), dbOnlyRec); errSaveDBOnly != nil {
			t.Fatalf("PostgresStore.Save(db-only) error: %v", errSaveDBOnly)
		}
		if rows["db-only-456"] != otherAccount {
			t.Fatalf("DB-only row = %q, want unchanged", rows["db-only-456"])
		}
		if _, exists := rows["db-only-456.json"]; !exists {
			t.Fatalf("DB row db-only-456.json missing, rows=%v", rows)
		}
	})

	t.Run("object", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		objects := map[string]string{
			"auths/" + bareID: otherAccount,
		}
		objStore := &ObjectTokenStore{
			authDir: authDir,
			cfg:     ObjectStoreConfig{Bucket: "bucket"},
			putObjectFn: func(_ context.Context, key string, data []byte, _ string) error {
				objects[key] = string(data)
				return nil
			},
			deleteObjectFn: func(_ context.Context, key string) error {
				delete(objects, key)
				return nil
			},
		}

		// 1. An explicit .json save leaves another account's local file and remote object in place.
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(otherAccount), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		rec := &cliproxyauth.Auth{
			ID:       bareID,
			FileName: jsonID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
		}
		if _, errSave := objStore.Save(context.Background(), rec); errSave != nil {
			t.Fatalf("ObjectTokenStore.Save error: %v", errSave)
		}
		if objects["auths/"+bareID] != otherAccount {
			t.Fatalf("extensionless remote object = %q, want unchanged", objects["auths/"+bareID])
		}
		if _, exists := objects["auths/"+jsonID]; !exists {
			t.Fatalf("remote json object missing, objects=%v", objects)
		}
		if raw, errRead := os.ReadFile(legacyPath); errRead != nil || string(raw) != otherAccount {
			t.Fatalf("extensionless local file = %q, %v, want unchanged", raw, errRead)
		}

		// 2. Delete(bareID) and its retry remove only bareID locally and remotely.
		for attempt := range 2 {
			if errDel := objStore.Delete(context.Background(), bareID); errDel != nil {
				t.Fatalf("ObjectTokenStore.Delete(bareID) attempt %d error: %v", attempt, errDel)
			}
			if _, exists := objects["auths/"+bareID]; exists {
				t.Fatalf("extensionless remote object should be deleted, objects=%v", objects)
			}
			if _, exists := objects["auths/"+jsonID]; !exists {
				t.Fatalf("attempt %d: remote json object must remain intact, objects=%v", attempt, objects)
			}
			if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
				t.Fatalf("attempt %d: local json file must remain intact: %v", attempt, errStat)
			}
		}
	})
}
