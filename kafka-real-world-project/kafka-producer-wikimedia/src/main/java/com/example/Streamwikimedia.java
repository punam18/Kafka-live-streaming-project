package com.example;

import java.net.HttpURLConnection;
import java.net.URL;

public class Streamwikimedia {
    public static void main(String[] args) throws Exception {
        URL url = new URL("https://stream.wikimedia.org/v2/stream/recentchange");
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.connect();
        System.out.println("Response Code: " + conn.getResponseCode());
    }

}
