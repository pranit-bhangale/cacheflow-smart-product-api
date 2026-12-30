package com.pranit.product.model;

import com.pranit.product.aop.annotation.RateLimit;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RateLimitPolicyTest {

    @RateLimit(limit = 5, window = 10, windowUnit = TimeUnit.SECONDS, cooldown = 30, cooldownUnit = TimeUnit.SECONDS)
    void defaultNameEndpoint() {
    }

    @RateLimit(name = "otp", limit = 3, window = 1, windowUnit = TimeUnit.MINUTES,
            cooldown = 0, key = RateLimit.KeyType.EXPRESSION, keyExpression = "")
    void missingExpressionEndpoint() {
    }

    @RateLimit(limit = 0, window = 10)
    void invalidLimitEndpoint() {
    }

    @Test
    void buildsPolicyUsingDefaultNameWhenBlank() throws Exception {
        Method m = RateLimitPolicyTest.class.getDeclaredMethod("defaultNameEndpoint");
        RateLimit annotation = m.getAnnotation(RateLimit.class);

        RateLimitPolicy policy = RateLimitPolicy.from(annotation, "Test#defaultName#0");

        assertThat(policy.name()).isEqualTo("Test#defaultName#0");
        assertThat(policy.limit()).isEqualTo(5);
        assertThat(policy.windowMs()).isEqualTo(10_000L);
        assertThat(policy.cooldownMs()).isEqualTo(30_000L);
        assertThat(policy.failOpen()).isTrue();
    }

    @Test
    void rejectsExpressionKeyTypeWithoutExpression() throws Exception {
        Method m = RateLimitPolicyTest.class.getDeclaredMethod("missingExpressionEndpoint");
        RateLimit annotation = m.getAnnotation(RateLimit.class);

        assertThatThrownBy(() -> RateLimitPolicy.from(annotation, "otp"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("keyExpression is required");
    }

    @Test
    void rejectsNonPositiveLimit() throws Exception {
        Method m = RateLimitPolicyTest.class.getDeclaredMethod("invalidLimitEndpoint");
        RateLimit annotation = m.getAnnotation(RateLimit.class);

        assertThatThrownBy(() -> RateLimitPolicy.from(annotation, "invalid"))
                .isInstanceOf(IllegalStateException.class);
    }
}
