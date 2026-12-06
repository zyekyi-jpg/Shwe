package com.iris.financetracker;

import android.os.Bundle;
import com.getcapacitor.BridgeActivity;

public class MainActivity extends BridgeActivity {
    @Override
    public void onCreate(Bundle savedInstanceState) {
        registerPlugin(IrisDownloadsPlugin.class);
        super.onCreate(savedInstanceState);
    }
}
