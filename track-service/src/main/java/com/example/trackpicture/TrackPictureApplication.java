package com.example.trackpicture;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class TrackPictureApplication {

    public static void main(String[] args) {
        SpringApplication.run(TrackPictureApplication.class, args);
    }
}
