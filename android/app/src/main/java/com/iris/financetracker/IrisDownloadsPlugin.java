package com.iris.financetracker;

import android.app.Activity;
import android.content.ContentResolver;
import android.content.ContentValues;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.Environment;
import android.provider.MediaStore;
import android.util.Base64;
import androidx.activity.result.ActivityResult;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.ActivityCallback;
import com.getcapacitor.annotation.CapacitorPlugin;
import java.io.OutputStream;

@CapacitorPlugin(name = "IrisDownloads")
public class IrisDownloadsPlugin extends Plugin {
    private static final int MAX_BYTES = 64 * 1024 * 1024;
    private byte[] pendingBytes;

    @PluginMethod
    public void saveFile(PluginCall call) {
        String base64 = call.getString("base64");
        String rawName = call.getString("filename", "shwe-wallet-backup.json");
        String mimeType = call.getString("mimeType", "application/octet-stream");

        if (base64 == null || base64.isEmpty()) {
            call.reject("Missing file data", "INVALID_ARGUMENT");
            return;
        }

        byte[] data;
        try {
            data = Base64.decode(base64, Base64.DEFAULT);
        } catch (IllegalArgumentException e) {
            call.reject("Invalid base64 data", "INVALID_ARGUMENT");
            return;
        }

        if (data.length > MAX_BYTES) {
            call.reject("File exceeds 64 MiB limit", "INVALID_ARGUMENT");
            return;
        }

        String filename = rawName.replaceAll("[\\\\/:*?\"<>|]", "_").trim();
        if (filename.isEmpty()) filename = "shwe-wallet-backup.json";

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            try {
                ContentResolver resolver = getContext().getContentResolver();
                ContentValues values = new ContentValues();
                values.put(MediaStore.MediaColumns.DISPLAY_NAME, filename);
                values.put(MediaStore.MediaColumns.MIME_TYPE, mimeType);
                values.put(MediaStore.MediaColumns.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS + "/ShweWallet");
                values.put(MediaStore.MediaColumns.IS_PENDING, 1);

                Uri uri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values);
                if (uri == null) {
                    call.reject("Failed to create MediaStore entry", "SAVE_FAILED");
                    return;
                }

                try (OutputStream out = resolver.openOutputStream(uri)) {
                    if (out == null) throw new Exception("Cannot open output stream");
                    out.write(data);
                    out.flush();
                }

                ContentValues done = new ContentValues();
                done.put(MediaStore.MediaColumns.IS_PENDING, 0);
                resolver.update(uri, done, null, null);

                JSObject ret = new JSObject();
                ret.put("saved", true);
                ret.put("uri", uri.toString());
                ret.put("path", "Downloads/ShweWallet/" + filename);
                ret.put("filename", filename);
                call.resolve(ret);
            } catch (Exception e) {
                call.reject("Failed to save file: " + e.getMessage(), "SAVE_FAILED");
            }
        } else {
            if (pendingBytes != null) {
                call.reject("Another save operation is in progress", "BUSY");
                return;
            }
            pendingBytes = data;
            Intent intent = new Intent(Intent.ACTION_CREATE_DOCUMENT);
            intent.addCategory(Intent.CATEGORY_OPENABLE);
            intent.setType(mimeType);
            intent.putExtra(Intent.EXTRA_TITLE, filename);
            startActivityForResult(call, intent, "handleCreateDocumentResult");
        }
    }

    @ActivityCallback
    private void handleCreateDocumentResult(PluginCall call, ActivityResult result) {
        byte[] data = pendingBytes;
        pendingBytes = null;
        if (call == null) return;
        if (result.getResultCode() != Activity.RESULT_OK || result.getData() == null || result.getData().getData() == null) {
            call.reject("Save cancelled", "CANCELLED");
            return;
        }
        Uri uri = result.getData().getData();
        try (OutputStream out = getContext().getContentResolver().openOutputStream(uri)) {
            if (out == null || data == null) throw new Exception("Output stream unavailable");
            out.write(data);
            out.flush();
            JSObject ret = new JSObject();
            ret.put("saved", true);
            ret.put("uri", uri.toString());
            ret.put("path", uri.toString());
            ret.put("filename", uri.getLastPathSegment() != null ? uri.getLastPathSegment() : "backup");
            call.resolve(ret);
        } catch (Exception e) {
            call.reject("Failed to write file: " + e.getMessage(), "SAVE_FAILED");
        }
    }
}
