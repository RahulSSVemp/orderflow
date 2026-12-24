package dev.orderflow.payment.provider;

import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Lets a demo or a test make payments fail or slow down while the service is running. */
@RestController
@RequestMapping("/mock-provider")
public class MockProviderController {

    private final MockPaymentProvider provider;

    public MockProviderController(MockPaymentProvider provider) {
        this.provider = provider;
    }

    @GetMapping
    public MockProviderSettings get() {
        return provider.getSettings();
    }

    @PutMapping
    public MockProviderSettings update(@Valid @RequestBody MockProviderSettings settings) {
        provider.setSettings(settings);
        return settings;
    }
}
