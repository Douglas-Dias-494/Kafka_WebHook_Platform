package dev.hookhub;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class HookhubApplication {

    public static void main(String[] args) {
        SpringApplication.run(HookhubApplication.class, args);
    }
}
