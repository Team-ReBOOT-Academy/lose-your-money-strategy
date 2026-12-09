package ru.kutalev.strategy.infrastructure.in.web;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import ru.kutalev.strategy.application.port.in.GetHealthUseCase;
import ru.kutalev.strategy.domain.model.HealthStatus;
import ru.kutalev.strategy.domain.model.ServiceStatus;

import java.util.Map;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(HealthController.class)
class HealthControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private GetHealthUseCase getHealthUseCase;

    @Test
    void healthEndpointReturnsRequiredJsonContract() throws Exception {
        when(getHealthUseCase.getHealth()).thenReturn(
                new HealthStatus(ServiceStatus.UP, "lose-your-money-strategy", "1.0.0", Map.of())
        );

        mockMvc.perform(get("/health"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.service").value("lose-your-money-strategy"))
                .andExpect(jsonPath("$.version").value("1.0.0"))
                .andExpect(jsonPath("$.components").isMap());
    }
}
