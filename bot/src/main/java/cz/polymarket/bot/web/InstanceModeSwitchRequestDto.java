package cz.polymarket.bot.web;

/**
 * Request body for {@code POST /api/strategies/{id}/mode}.
 *
 * @param mode target mode string ({@code "LIVE"}, {@code "PAPER"}, or {@code "OFF"})
 */
public record InstanceModeSwitchRequestDto(String mode) {
}
