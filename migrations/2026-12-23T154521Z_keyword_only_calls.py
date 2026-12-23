"""
Pass the arguments of the getters and setters, that the Tinkerforge sensors and LabNodes call in `on_connect`, by name.

tinkerforge-async 3.4.0 and labnode-async 1.4.0 only accept the arguments of their getters and setters by name, so
the positional arguments in `args` move to `kwargs`:

    {"function": "set_status_led_config", "args": [0], "kwargs": {}}
    {"function": "set_status_led_config", "args": [], "kwargs": {"config": 0}}

In addition, the argument `debounce` of `set_debounce_period()` is named `debounce_period` now. The calls of other
functions are not changed.

The config of a sensor does not contain its device type, and some functions have other arguments on other devices, e.g.
`set_configuration()`. The names are found by the function, the number of its arguments and those already passed by
name. If several names are possible, the migration fails with the list of these calls, and nothing is changed. Pass
their arguments by name first, which the previous version of Kraken accepts as well.

A call, that does not fit the function on any device, is not changed and logged. It did not work before either.

The rollback only passes the argument of `set_debounce_period()` by position, because its name was different. The
previous version accepts the other arguments by name.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name,line-too-long,too-many-lines
import logging
from typing import Any

from errors import MigrationError

# Enable it together with the update to tinkerforge-async 3.4.0 and labnode-async 1.4.0. They refuse the calls of a
# config, that was not migrated, and the versions before do not know the new name of the argument `debounce`.
ENABLED = False

SENSOR_COLLECTION = "Sensor"
# The functions by the type of the sensor, with the names of their arguments in the order of their positions. Those in
# brackets are optional. A function, whose arguments depend on the device, has several entries.
PARAMETERS: dict[str, dict[str, tuple[str, ...]]] = {
    "labnode": {
        "get_by_function_id": ("function_id",),
        "get_kd": ("[config_id]",),
        "get_ki": ("[config_id]",),
        "get_kp": ("[config_id]",),
        "get_setpoint": ("[config_id]",),
        "set_auto_resume": ("value",),
        "set_dac_gain": ("enable",),
        "set_enabled": ("enabled",),
        "set_input": ("value [return_output]",),
        "set_kd": ("kd [config_id]",),
        "set_ki": ("ki [config_id]",),
        "set_kp": ("kp [config_id]",),
        "set_lower_output_limit": ("limit",),
        "set_mac_address": ("mac",),
        "set_output": ("value",),
        "set_pid_feedback_direction": ("feedback",),
        "set_secondary_config": ("config_id",),
        "set_secondary_pid_update_interval": ("value",),
        "set_serial": ("serial",),
        "set_setpoint": ("value [config_id]",),
        "set_timeout": ("timeout",),
        "set_upper_output_limit": ("limit",),
        "set_uuid": ("uuid",),
    },
    "tinkerforge": {
        "cardemu_set_tag_id": ("tag_id_length tag_id_data [response_expected]",),
        "get_acceleration": ("servo_num",),
        "get_adc_channel_config": ("channel",),
        "get_adc_channel_value": ("channel",),
        "get_calibration": ("typ",),
        "get_callback_configuration": ("sid",),
        "get_channel_led_config": ("channel",),
        "get_channel_led_status_config": ("channel",),
        "get_configuration": ("channel",),
        "get_count": ("reset",),
        "get_counter": ("channel", "reset_counter"),
        "get_counter_active": ("channel",),
        "get_counter_configuration": ("channel",),
        "get_current": ("channel", "sensor"),
        "get_current_callback_configuration": ("channel",),
        "get_current_callback_period": ("sensor",),
        "get_current_callback_threshold": ("sensor",),
        "get_current_position": ("servo_channel", "servo_num"),
        "get_current_velocity": ("servo_channel", "servo_num"),
        "get_custom_character": ("index",),
        "get_custom_program_option_names": ("program_id session_id",),
        "get_custom_program_option_value": ("program_id name_string_id session_id",),
        "get_default_text": ("line",),
        "get_degree": ("servo_channel", "servo_num"),
        "get_directory_name": ("directory_id session_id",),
        "get_edge_count": (
            "channel [reset_counter]",
            "channel reset_counter",
            "pin [reset_counter]",
            "pin reset_counter",
            "reset_counter",
        ),
        "get_edge_count_callback_configuration": ("channel",),
        "get_edge_count_config": ("pin",),
        "get_edge_count_configuration": ("channel",),
        "get_enabled": ("servo_channel",),
        "get_extension_type": ("extension",),
        "get_file_events": ("file_id",),
        "get_file_info": ("file_id session_id",),
        "get_file_position": ("file_id",),
        "get_gpio_action": ("channel",),
        "get_gpio_configuration": ("channel",),
        "get_gpio_input": ("port pin",),
        "get_gpio_led_config": ("channel",),
        "get_gui_button": ("index",),
        "get_gui_button_pressed": ("index",),
        "get_gui_graph_configuration": ("index",),
        "get_gui_graph_data": ("index",),
        "get_gui_graph_data_low_level": ("index",),
        "get_gui_slider": ("index",),
        "get_gui_slider_value": ("index",),
        "get_gui_tab_icon": ("index",),
        "get_gui_tab_text": ("index",),
        "get_input_value_callback_configuration": ("channel",),
        "get_last_spawned_program_process": ("program_id session_id",),
        "get_led_values": ("index length",),
        "get_led_values_low_level": ("index length",),
        "get_list_item": ("list_id index session_id",),
        "get_list_length": ("list_id",),
        "get_monoflop": ("channel", "pin", "relay"),
        "get_motion_configuration": ("servo_channel",),
        "get_next_directory_entry": ("directory_id session_id",),
        "get_period": ("servo_channel", "servo_num"),
        "get_port": ("port",),
        "get_port_configuration": ("port",),
        "get_port_interrupt": ("port",),
        "get_port_monoflop": ("port pin",),
        "get_position": ("servo_channel", "servo_num"),
        "get_position_reached_callback_configuration": ("servo_channel",),
        "get_process_command": ("process_id session_id",),
        "get_process_identity": ("process_id",),
        "get_process_state": ("process_id",),
        "get_process_stdio": ("process_id session_id",),
        "get_processes": ("session_id",),
        "get_program_command": ("program_id session_id",),
        "get_program_identifier": ("program_id session_id",),
        "get_program_root_directory": ("program_id session_id",),
        "get_program_schedule": ("program_id session_id",),
        "get_program_scheduler_state": ("program_id session_id",),
        "get_program_stdio_redirection": ("program_id session_id",),
        "get_programs": ("session_id",),
        "get_protocol1_bricklet_name": ("bricklet_port", "port"),
        "get_pulse_width": ("servo_channel", "servo_num"),
        "get_pwm_configuration": ("channel",),
        "get_read_filter_configuration": ("buffer_index",),
        "get_rgb_values": ("index length",),
        "get_rgbw_values": ("index length",),
        "get_sampling_point": ("position",),
        "get_satellite_status": ("satellite_system satellite_number",),
        "get_satellite_system_status": ("satellite_system",),
        "get_satellite_system_status_low_level": ("satellite_system",),
        "get_selected_segment": ("segment",),
        "get_send_timeout_count": ("communication_method",),
        "get_sensor_data": ("identifier",),
        "get_servo_current": ("servo_channel", "servo_num"),
        "get_servo_current_configuration": ("servo_channel",),
        "get_signal_data": ("channel",),
        "get_spitfp_baudrate": ("bricklet_port",),
        "get_spitfp_error_count": ("bricklet_port",),
        "get_station_data": ("identifier",),
        "get_string_chunk": ("string_id offset",),
        "get_string_length": ("string_id",),
        "get_value": ("sid",),
        "get_value_callback_configuration": ("channel",),
        "get_velocity": ("servo_num",),
        "get_voltage": ("channel",),
        "get_voltage_callback_configuration": ("channel",),
        "get_voltage_callback_period": ("channel",),
        "get_voltage_callback_threshold": ("channel",),
        "get_wifi_certificate": ("index",),
        "is_button_pressed": ("button",),
        "is_enabled": ("servo_num",),
        "set_acceleration": ("[acceleration] [response_expected]", "servo_num [acceleration] [response_expected]"),
        "set_acceleration_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_acceleration_callback_period": ("[period] [response_expected]",),
        "set_acceleration_callback_threshold": (
            "[option] [min_x] [max_x] [min_y] [max_y] [min_z] [max_z] [response_expected]",
        ),
        "set_acceleration_period": ("[period] [response_expected]",),
        "set_acceleration_range": ("range_ [response_expected]",),
        "set_adc_channel_config": ("channel enable [response_expected]",),
        "set_adc_values_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_air_pressure": ("[air_pressure] [response_expected]",),
        "set_air_pressure_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_air_pressure_callback_period": ("[period] [response_expected]",),
        "set_air_pressure_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_alarm": (
            "month day hour minute second weekday interval [response_expected]",
            "start_frequency end_frequency step_size step_delay volume duration [response_expected]",
        ),
        "set_all_callback_configuration": ("[period] [response_expected]",),
        "set_all_counter": ("counter [response_expected]",),
        "set_all_counter_active": ("active [response_expected]",),
        "set_all_counter_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_all_data_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_all_data_period": ("[period] [response_expected]",),
        "set_all_input_value_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_all_signal_data_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_all_value_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_all_values_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_all_voltages_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_altitude_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_altitude_callback_period": ("[period] [response_expected]",),
        "set_altitude_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_ambient_temperature_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_ambient_temperature_callback_period": ("[period] [response_expected]",),
        "set_ambient_temperature_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_analog_value_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_analog_value_callback_period": ("[period] [response_expected]",),
        "set_analog_value_callback_threshold": (
            "[option] [min_x] [max_x] [min_y] [max_y] [response_expected]",
            "[option] [minimum] [maximum] [response_expected]",
        ),
        "set_angular_velocity_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_angular_velocity_period": ("[period] [response_expected]",),
        "set_auto_truncate": ("[length] [response_expected]",),
        "set_automatic_self_calibration": ("[enabled] [response_expected]",),
        "set_averaging": (
            "[average] [response_expected]",
            "[moving_average_pressure] [average_pressure] [average_temperature] [response_expected]",
        ),
        "set_background_calibration_duration": ("[duration] [response_expected]",),
        "set_basic_configuration": (
            "[standstill_current] [motor_run_current] [standstill_delay_time] [power_down_time] [stealth_threshold] [coolstep_threshold] [classic_threshold] [high_velocity_chopper_mode] [response_expected]",
        ),
        "set_beep": ("frequency volume duration [response_expected]",),
        "set_blue": ("blue [response_expected]",),
        "set_bootloader_mode": ("mode",),
        "set_break_condition": ("break_time [response_expected]",),
        "set_bricklet_power": ("[bricklet_power] [response_expected]",),
        "set_bricklet_xmc_flash_config": ("config parameter1 parameter2 data",),
        "set_bricklet_xmc_flash_data": ("data",),
        "set_bricklets_enabled": ("bricklets_enabled [response_expected]",),
        "set_brightness": ("[brightness] [response_expected]",),
        "set_buffer_config": ("[send_buffer_size] [receive_buffer_size] [response_expected]",),
        "set_calibration": (
            "gain_multiplier gain_divisor [response_expected]",
            "measured_air_pressure actual_air_pressure [response_expected]",
            "offset gain [response_expected]",
            "offset multiplier divisor [response_expected]",
            "typ data [response_expected]",
            "voltage_multiplier voltage_divisor current_multiplier current_divisor [response_expected]",
        ),
        "set_callback_configuration": (
            "sid [period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_capture_input_callback_configuration": ("enable [time_between_capture] [response_expected]",),
        "set_ccw_led_config": ("[config] [response_expected]",),
        "set_channel_led_config": ("channel [config] [response_expected]", "channel config [response_expected]"),
        "set_channel_led_status_config": ("channel minimum maximum config [response_expected]",),
        "set_channel_mapping": ("[mapping] [response_expected]",),
        "set_chibi_address": ("address [response_expected]",),
        "set_chibi_channel": ("channel [response_expected]",),
        "set_chibi_frequency": ("frequency [response_expected]",),
        "set_chibi_master_address": ("address [response_expected]",),
        "set_chibi_slave_addresses": ("addresses [response_expected]",),
        "set_chip_type": ("[chip] [response_expected]",),
        "set_clock_frequency": ("[frequency] [response_expected]",),
        "set_co2_concentration_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_co2_concentration_callback_period": ("[period] [response_expected]",),
        "set_co2_concentration_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_color": ("[red] [green] [blue] [response_expected]",),
        "set_color_calibration": ("[red] [green] [blue] [response_expected]",),
        "set_color_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_color_callback_period": ("[period] [response_expected]",),
        "set_color_callback_threshold": (
            "[option] [min_r] [max_r] [min_g] [max_g] [min_b] [max_b] [min_c] [max_c] [response_expected]",
        ),
        "set_color_temperature_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_color_temperature_callback_period": ("[period] [response_expected]",),
        "set_communication_led_config": ("[config] [response_expected]",),
        "set_config": ("[cursor] [blinking] [response_expected]", "[gain] [integration_time] [response_expected]"),
        "set_configuration": (
            "[acquisition_count] [enable_quick_termination] [threshold_value] [measurement_frequency] [response_expected]",
            "[averaging] [sensor_type] [line_filter] [response_expected]",
            "[averaging] [thermocouple_type] [filter_] [response_expected]",
            "[averaging] [voltage_conversion_time] [current_conversion_time] [response_expected]",
            "[baud_rate] [transceiver_mode] [write_timeout] [response_expected]",
            "[baudrate] [parity] [stopbits] [wordlength] [flowcontrol] [response_expected]",
            "[baudrate] [parity] [stopbits] [wordlength] [hardware_flowcontrol] [software_flowcontrol] [response_expected]",
            "[data_rate] [background_calibration] [response_expected]",
            "[data_rate] [full_scale] [filter_bandwidth] [response_expected]",
            "[data_rate] [full_scale] [response_expected]",
            "[fft_size] [weighting] [response_expected]",
            "[gain] [integration_time] [response_expected]",
            "[illuminance_range] [integration_time] [response_expected]",
            "[integration_time] [response_expected]",
            "[rate] [gain] [response_expected]",
            "[voltage_range] [current_range] [response_expected]",
            "channel [direction] [value] [response_expected]",
            "illuminance_range integration_time [response_expected]",
            "selection_mask [direction] [value] [response_expected]",
        ),
        "set_continuous_acceleration_configuration": (
            "[enable_x] [enable_y] [enable_z] [resolution] [response_expected]",
        ),
        "set_convergence_speed": ("[speed] [response_expected]",),
        "set_coolstep_configuration": (
            "[minimum_stallguard_value] [maximum_stallguard_value] [current_up_step_width] [current_down_step_width] [minimum_current] [stallguard_threshold_value] [stallguard_mode] [response_expected]",
        ),
        "set_coordinates_callback_period": ("[period] [response_expected]",),
        "set_count_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_count_callback_period": ("[period] [response_expected]",),
        "set_count_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_counter": ("channel counter [response_expected]",),
        "set_counter_active": ("channel [active] [response_expected]",),
        "set_counter_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_counter_config": ("[high_threshold] [low_threshold] [debounce] [response_expected]",),
        "set_counter_configuration": (
            "channel [count_edge] [count_direction] [duty_cycle_prescaler] [frequency_integration_time] [response_expected]",
        ),
        "set_current": ("current [response_expected]",),
        "set_current_calibration": ("offset [response_expected]",),
        "set_current_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
            "channel [period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_current_callback_period": ("[period] [response_expected]", "sensor [period] [response_expected]"),
        "set_current_callback_threshold": (
            "[option] [minimum] [maximum] [response_expected]",
            "sensor [option] [minimum] [maximum] [response_expected]",
        ),
        "set_current_position": ("position [response_expected]",),
        "set_current_velocity_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_current_velocity_period": ("[period] [response_expected]",),
        "set_custom_character": ("index character [response_expected]",),
        "set_custom_program_option_value": ("program_id name_string_id value_string_id",),
        "set_cw_led_config": ("[config] [response_expected]",),
        "set_date_time": ("year month day hour minute second centisecond weekday [response_expected]",),
        "set_date_time_callback_configuration": ("[period] [response_expected]",),
        "set_date_time_callback_period": ("[period] [response_expected]",),
        "set_debounce_period": ("[debounce_period] [response_expected]",),
        "set_decay": ("[decay] [response_expected]",),
        "set_decibel_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_default_text": ("line text [response_expected]",),
        "set_default_text_counter": ("[counter] [response_expected]",),
        "set_degree": (
            "servo_channel [minimum] [maximum] [response_expected]",
            "servo_num [minimum] [maximum] [response_expected]",
        ),
        "set_detection_led_config": ("[config] [response_expected]",),
        "set_display_configuration": (
            "[contrast] [backlight] [invert] [automatic_draw] [response_expected]",
            "[contrast] [invert] [automatic_draw] [response_expected]",
            "[contrast] [invert] [response_expected]",
        ),
        "set_display_driver": ("display_driver [response_expected]",),
        "set_display_type": ("display_type [response_expected]",),
        "set_distance_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_distance_callback_period": ("[period] [response_expected]",),
        "set_distance_callback_threshold": (
            "[option] [minimum] [maximum] [response_expected]",
            "option minimum maximum [response_expected]",
        ),
        "set_distance_led_config": ("[config] [response_expected]",),
        "set_dmx_mode": ("[dmx_mode] [response_expected]",),
        "set_drive_mode": ("[mode] [response_expected]",),
        "set_dust_density_callback_period": ("[period] [response_expected]",),
        "set_dust_density_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_edge_count_callback_configuration": ("channel [period] [value_has_to_change] [response_expected]",),
        "set_edge_count_callback_period": ("[period] [response_expected]",),
        "set_edge_count_config": (
            "[edge_type] [debounce] [response_expected]",
            "pin [edge_type] [debounce] [response_expected]",
            "selection_mask [edge_type] [debounce] [response_expected]",
        ),
        "set_edge_count_configuration": ("channel [edge_type] [debounce] [response_expected]",),
        "set_edge_interrupt": ("[edges] [response_expected]",),
        "set_electrode_config": ("[enabled_electrodes] [response_expected]", "enabled_electrodes [response_expected]"),
        "set_electrode_sensitivity": ("[sensitivity] [response_expected]",),
        "set_emergency_shutdown_callback_configuration": ("[enabled] [response_expected]",),
        "set_emissivity": ("[emissivity] [response_expected]",),
        "set_enable": ("[enable] [response_expected]", "servo_channel [enable] [response_expected]"),
        "set_enabled": ("[enabled] [response_expected]", "enabled [response_expected]"),
        "set_energy_data_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_error_led_config": ("[config] [response_expected]",),
        "set_error_occurred_callback_configuration": ("[enabled] [response_expected]",),
        "set_ethernet_authentication_secret": ("secret [response_expected]",),
        "set_ethernet_configuration": ("connection [ip_address] [subnet_mask] [gateway] [port] [response_expected]",),
        "set_ethernet_hostname": ("hostname [response_expected]",),
        "set_ethernet_mac_address": ("mac_address [response_expected]",),
        "set_ethernet_websocket_configuration": ("sockets port [response_expected]",),
        "set_extension_type": ("extension exttype [response_expected]",),
        "set_ffc_shutter_mode": (
            "[shutter_mode] [temp_lockout_state] [video_freeze_during_ffc] [ffc_desired] [elapsed_time_since_last_ffc] [desired_ffc_period] [explicit_cmd_to_open] [desired_ffc_temp_delta] [imminent_delay] [response_expected]",
        ),
        "set_file_events": ("file_id events",),
        "set_file_position": ("file_id offset origin",),
        "set_filter_configuration": ("[iir_bypass] [low_pass_filter] [response_expected]",),
        "set_fix_led_config": ("[config] [response_expected]",),
        "set_flux_linear_parameters": (
            "[scene_emissivity] [temperature_background] [tau_window] [temperatur_window] [tau_atmosphere] [temperature_atmosphere] [reflection_window] [temperature_reflection] [response_expected]",
        ),
        "set_forced_recalibration": ("co2_concentration [response_expected]",),
        "set_frame_callback_config": (
            "[frame_started_callback_enabled] [frame_available_callback_enabled] [frame_callback_enabled] [frame_error_count_callback_enabled] [response_expected]",
        ),
        "set_frame_duration": ("[duration] [response_expected]", "[frame_duration] [response_expected]"),
        "set_frame_read_callback_configuration": ("[enabled] [response_expected]",),
        "set_frame_readable_callback_configuration": (
            "[enabled] [response_expected]",
            "[frame_size] [response_expected]",
        ),
        "set_frame_started_callback_configuration": ("[enable] [response_expected]",),
        "set_gain": ("gain [response_expected]",),
        "set_gpio_action": ("channel [action] [response_expected]",),
        "set_gpio_config": ("port pin mode input_hysteresis output_level [response_expected]",),
        "set_gpio_configuration": ("channel [debounce] [stop_deceleration] [response_expected]",),
        "set_gpio_led_config": ("channel [config] [response_expected]",),
        "set_gravity_vector_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_gravity_vector_period": ("[period] [response_expected]",),
        "set_green": ("green [response_expected]",),
        "set_group": ("group [response_expected]",),
        "set_gui_button": ("index position_x position_y width height text [response_expected]",),
        "set_gui_button_pressed_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_gui_graph_configuration": (
            "index graph_type position_x position_y width height text_x text_y [response_expected]",
        ),
        "set_gui_graph_data": ("index data",),
        "set_gui_graph_data_low_level": ("index data_length data_chunk_offset data_chunk_data [response_expected]",),
        "set_gui_slider": ("index position_x position_y length direction value [response_expected]",),
        "set_gui_slider_value_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_gui_tab_configuration": ("[change_tab_config] [clear_gui] [response_expected]",),
        "set_gui_tab_icon": ("index icon [response_expected]",),
        "set_gui_tab_selected": ("index [response_expected]",),
        "set_gui_tab_selected_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_gui_tab_text": ("index text [response_expected]",),
        "set_heading_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_heater_configuration": ("[heater_config] [response_expected]",),
        "set_high_contrast_config": (
            "region_of_interest dampening_factor clip_limit [empty_counts] [response_expected]",
        ),
        "set_humidity_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_humidity_callback_period": ("[period] [response_expected]",),
        "set_humidity_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_i2c_mode": ("[mode] [response_expected]",),
        "set_iaq_index_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_illuminance_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_illuminance_callback_period": ("[period] [response_expected]",),
        "set_illuminance_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_image_transfer_config": ("[config] [response_expected]",),
        "set_indicator": ("[top_left] [top_right] [bottom] [response_expected]",),
        "set_info_led_config": ("[config] [response_expected]",),
        "set_input_value_callback_configuration": ("channel [period] [value_has_to_change] [response_expected]",),
        "set_input_voltage_configuration": ("[averaging_duration] [response_expected]",),
        "set_intensity_callback_period": ("[period] [response_expected]",),
        "set_intensity_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_interrupt": ("interrupt_mask [response_expected]",),
        "set_led_state": ("[led_l] [led_r] [response_expected]",),
        "set_led_values": ("index value",),
        "set_led_values_low_level": ("index value_length value_chunk_offset value_chunk_data [response_expected]",),
        "set_light": ("[enable] [response_expected]",),
        "set_linear_acceleration_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_linear_acceleration_period": ("[period] [response_expected]",),
        "set_long_wifi_key": ("key [response_expected]",),
        "set_magnetic_field_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_magnetic_field_period": ("[period] [response_expected]",),
        "set_magnetic_flux_density_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
            "[period] [value_has_to_change] [response_expected]",
        ),
        "set_magnetometer_range": ("range_ [response_expected]",),
        "set_max_velocity": ("velocity [response_expected]",),
        "set_maximum_timeout": ("[timeout] [response_expected]",),
        "set_minimum_voltage": ("[voltage] [response_expected]",),
        "set_misc_configuration": (
            "[disable_short_to_ground_protection] [synchronize_phase_frequency] [response_expected]",
        ),
        "set_modbus_configuration": ("[slave_address] [master_request_timeout] [response_expected]",),
        "set_mode": ("[mode] [response_expected]",),
        "set_moisture_callback_period": ("[period] [response_expected]",),
        "set_moisture_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_monoflop": (
            "channel value time [response_expected]",
            "relay state time [response_expected]",
            "selection_mask value_mask time [response_expected]",
            "state time [response_expected]",
        ),
        "set_motion": ("[acceleration] [deceleration] [response_expected]",),
        "set_motion_callback_period": ("[period] [response_expected]",),
        "set_motion_configuration": ("servo_channel [velocity] [acceleration] [deceleration] [response_expected]",),
        "set_motor_current": ("[current] [response_expected]",),
        "set_motor_position": ("position drive_mode hold_position [response_expected]",),
        "set_motor_stalled_callback_configuration": ("[enabled] [response_expected]",),
        "set_moving_average": (
            "[average] [response_expected]",
            "[distance_average_length] [velocity_average_length] [response_expected]",
        ),
        "set_moving_average_configuration": (
            "[moving_average_length] [response_expected]",
            "[moving_average_length_air_pressure] [moving_average_length_temperature] [response_expected]",
            "[moving_average_length_humidity] [moving_average_length_temperature] [response_expected]",
            "[moving_average_length_resistance] [moving_average_length_temperature] [response_expected]",
        ),
        "set_noise_rejection_filter": ("[line_filter] [response_expected]",),
        "set_numeric_value": ("value [response_expected]",),
        "set_object_temperature_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_object_temperature_callback_period": ("[period] [response_expected]",),
        "set_object_temperature_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_offset": ("offset [response_expected]",),
        "set_offset_calibration": ("offset [response_expected]",),
        "set_orientation_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_orientation_period": ("[period] [response_expected]",),
        "set_out_led_config": ("[config] [response_expected]",),
        "set_out_led_status_config": ("[minimum] [maximum] [config] [response_expected]",),
        "set_output_voltage": ("[voltage] [response_expected]",),
        "set_oversampling": ("[oversampling] [response_expected]",),
        "set_period": ("servo_channel [period] [response_expected]", "servo_num [period] [response_expected]"),
        "set_pm_concentration_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_pm_count_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_port": ("port value_mask [response_expected]",),
        "set_port_configuration": ("port selection_mask direction [value] [response_expected]",),
        "set_port_interrupt": ("port interrupt_mask [response_expected]",),
        "set_port_monoflop": ("port selection_mask value_mask time [response_expected]",),
        "set_position": ("servo_channel position [response_expected]", "servo_num position [response_expected]"),
        "set_position_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
            "[period] [value_has_to_change] [response_expected]",
        ),
        "set_position_callback_period": ("[period] [response_expected]",),
        "set_position_callback_threshold": (
            "[option] [min_x] [max_x] [min_y] [max_y] [response_expected]",
            "[option] [minimum] [maximum] [response_expected]",
        ),
        "set_position_reached_callback_configuration": (
            "[enabled] [response_expected]",
            "servo_channel [enabled] [response_expected]",
        ),
        "set_power_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_power_callback_period": ("[period] [response_expected]",),
        "set_power_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_pressed_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_program_command": (
            "program_id executable_string_id arguments_list_id environment_list_id working_directory_string_id",
        ),
        "set_program_schedule": ("program_id start_mode continue_after_error start_interval start_fields_string_id",),
        "set_program_stdio_redirection": (
            "program_id stdin_redirection stdin_file_name_string_id stdout_redirection stdout_file_name_string_id stderr_redirection stderr_file_name_string_id",
        ),
        "set_pulse_width": (
            "servo_channel [minimum] [maximum] [response_expected]",
            "servo_num [minimum] [maximum] [response_expected]",
        ),
        "set_pwm_configuration": ("channel [frequency] [duty_cycle] [response_expected]",),
        "set_pwm_frequency": ("[frequency] [response_expected]",),
        "set_quaternion_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_quaternion_period": ("[period] [response_expected]",),
        "set_queue_configuration": (
            "write_buffer_size write_buffer_timeout write_backlog_size read_backlog_size read_buffer_sizes",
        ),
        "set_queue_configuration_low_level": (
            "write_buffer_size write_buffer_timeout write_backlog_size read_buffer_sizes_length read_buffer_sizes_data [read_backlog_size] [response_expected]",
        ),
        "set_range": ("[value] [response_expected]",),
        "set_read_callback": ("[enable] [response_expected]",),
        "set_read_filter": ("mode mask filter1 filter2 [response_expected]",),
        "set_read_filter_configuration": (
            "buffer_index filter_mode filter_mask filter_identifier [response_expected]",
        ),
        "set_red": ("red [response_expected]",),
        "set_reference_air_pressure": ("[air_pressure] [response_expected]",),
        "set_reflectivity_callback_period": ("[period] [response_expected]",),
        "set_reflectivity_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_remote_configuration": ("[remote_type] [minimum_repeats] [callback_enabled] [response_expected]",),
        "set_repeats": ("[repeats] [response_expected]",),
        "set_resistance_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_resistance_callback_period": ("[period] [response_expected]",),
        "set_resistance_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_resolution": ("[resolution] [response_expected]",),
        "set_rgb_value": ("[r] [g] [b] [response_expected]", "r g b [response_expected]"),
        "set_rgb_values": ("index length r g b [response_expected]",),
        "set_rgbw_values": ("index length r g b w [response_expected]",),
        "set_rs485_address": ("address [response_expected]",),
        "set_rs485_configuration": (
            "[baudrate] [parity] [stopbits] [wordlength] [duplex] [response_expected]",
            "speed parity stopbits [response_expected]",
        ),
        "set_rs485_slave_addresses": ("addresses [response_expected]",),
        "set_rtc_driver": ("rtc_driver [response_expected]",),
        "set_sample_rate": ("[rate] [response_expected]", "rate [response_expected]"),
        "set_samples_per_second": ("[sps] [response_expected]",),
        "set_sampling_point": ("position distance [response_expected]",),
        "set_sbas_config": ("[sbas_config] [response_expected]",),
        "set_segments": (
            "[segments] [brightness] [colon] [response_expected]",
            "[segments] [colon] [tick] [response_expected]",
        ),
        "set_selected_led_state": ("led state [response_expected]",),
        "set_selected_segment": ("segment value [response_expected]",),
        "set_selected_state": ("relay state [response_expected]",),
        "set_selected_value": ("channel value [response_expected]",),
        "set_selected_values": (
            "port selection_mask value_mask [response_expected]",
            "selection_mask value_mask [response_expected]",
        ),
        "set_sensitivity": ("[sensitivity] [response_expected]",),
        "set_sensor_callback_configuration": ("[enable_callback] [response_expected]",),
        "set_sensor_configuration": (
            "[data_rate] [air_pressure_low_pass_filter] [response_expected]",
            "[magnetometer_rate] [gyroscope_range] [gyroscope_bandwidth] [accelerometer_range] [accelerometer_bandwidth] [response_expected]",
        ),
        "set_sensor_connected_callback_configuration": ("[enabled] [response_expected]", "enabled [response_expected]"),
        "set_sensor_fusion_mode": ("[mode] [response_expected]",),
        "set_sensor_type": ("sensor [response_expected]",),
        "set_servo_current_configuration": ("servo_channel [averaging_duration] [response_expected]",),
        "set_simple_tag_seen_callback_configuration": ("[period] [response_expected]",),
        "set_sleep_mode": (
            "power_off_delay power_off_duration raspberry_pi_off bricklets_off enable_sleep_indicator [response_expected]",
        ),
        "set_spectrum_callback_configuration": ("[period] [response_expected]",),
        "set_speed_ramping": ("[acceleration] [deacceleration] [response_expected]",),
        "set_spitfp_baudrate": ("[baudrate] [response_expected]", "bricklet_port [baudrate] [response_expected]"),
        "set_spitfp_baudrate_config": ("[enable_dynamic_baudrate] [minimum_dynamic_baudrate] [response_expected]",),
        "set_spotmeter_config": ("region_of_interest [response_expected]",),
        "set_spreadcycle_configuration": (
            "[slow_decay_duration] [enable_random_slow_decay] [fast_decay_duration] [hysteresis_start_value] [hysteresis_end_value] [sine_wave_offset] [chopper_mode] [comparator_blank_time] [fast_decay_without_comparator] [response_expected]",
        ),
        "set_stack_current_callback_period": ("period [response_expected]",),
        "set_stack_current_callback_threshold": ("option minimum maximum [response_expected]",),
        "set_stack_voltage_callback_period": ("period [response_expected]",),
        "set_stack_voltage_callback_threshold": ("option minimum maximum [response_expected]",),
        "set_state": ("[relay1] [relay2] [response_expected]", "[state] [response_expected]"),
        "set_state_changed_callback_configuration": ("[enabled] [response_expected]",),
        "set_station_callback_configuration": ("[enable_callback] [response_expected]",),
        "set_statistics_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_status_callback_period": ("[period] [response_expected]",),
        "set_status_led_config": ("[config] [response_expected]",),
        "set_stealth_configuration": (
            "[enable_stealth] [amplitude] [gradient] [enable_autoscale] [force_symmetric] [freewheel_mode] [response_expected]",
        ),
        "set_step_configuration": ("[step_resolution] [interpolation] [response_expected]",),
        "set_step_mode": ("[mode] [response_expected]",),
        "set_steps": ("steps [response_expected]",),
        "set_string_chunk": ("string_id offset buffer",),
        "set_sync_rect": ("[sync_rect] [response_expected]",),
        "set_target_position": ("position [response_expected]",),
        "set_temperature_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
            "[period] [value_has_to_change] [response_expected]",
        ),
        "set_temperature_callback_period": ("[period] [response_expected]",),
        "set_temperature_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_temperature_offset": ("offset [response_expected]",),
        "set_temperature_period": ("[period] [response_expected]",),
        "set_thermal_shutdown": ("[temperature] [response_expected]",),
        "set_time_base": ("[time_base] [response_expected]",),
        "set_touch_gesture_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_touch_led_config": ("[config] [response_expected]",),
        "set_touch_position_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_touch_state_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_transceiver_configuration": ("[baud_rate] [sample_point] [transceiver_mode] [response_expected]",),
        "set_transformer_calibration": ("[voltage_ratio] [current_ratio] [phase_shift] [response_expected]",),
        "set_update_mode": ("[update_mode] [response_expected]",),
        "set_update_rate": ("[update_rate] [response_expected]",),
        "set_usb_voltage_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_usb_voltage_callback_period": ("period [response_expected]",),
        "set_usb_voltage_callback_threshold": ("option minimum maximum [response_expected]",),
        "set_uv_light_callback_period": ("[period] [response_expected]",),
        "set_uv_light_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_uva_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_uvb_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_uvi_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_value": (
            "[channel0] [channel1] [response_expected]",
            "value [response_expected]",
            "value_mask [response_expected]",
        ),
        "set_value_callback_configuration": ("channel [period] [value_has_to_change] [response_expected]",),
        "set_velocity": ("[velocity] [response_expected]", "servo_num [velocity] [response_expected]"),
        "set_velocity_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_velocity_callback_period": ("[period] [response_expected]",),
        "set_velocity_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_velocity_reached_callback_configuration": ("[enabled] [response_expected]",),
        "set_voltage": ("[voltage] [response_expected]", "voltage [response_expected]"),
        "set_voltage_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
            "channel [period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_voltage_callback_period": ("[period] [response_expected]", "channel [period] [response_expected]"),
        "set_voltage_callback_threshold": (
            "[option] [minimum] [maximum] [response_expected]",
            "channel [option] [minimum] [maximum] [response_expected]",
        ),
        "set_voltages_callback_configuration": ("[period] [value_has_to_change] [response_expected]",),
        "set_weight_callback_configuration": (
            "[period] [value_has_to_change] [option] [minimum] [maximum] [response_expected]",
        ),
        "set_weight_callback_period": ("[period] [response_expected]",),
        "set_weight_callback_threshold": ("[option] [minimum] [maximum] [response_expected]",),
        "set_wifi2_ap_configuration": (
            "[enable] [ssid] [ip_address] [subnet_mask] [gateway] [encryption] [hidden] [channel] [mac_address] [response_expected]",
        ),
        "set_wifi2_ap_password": ("password [response_expected]",),
        "set_wifi2_authentication_secret": ("secret [response_expected]",),
        "set_wifi2_client_configuration": (
            "[enable] [ssid] [ip_address] [subnet_mask] [gateway] [mac_address] [bssid] [response_expected]",
        ),
        "set_wifi2_client_hostname": ("[hostname] [response_expected]",),
        "set_wifi2_client_password": ("password [response_expected]",),
        "set_wifi2_configuration": (
            "[port] [websocket_port] [website_port] [phy_mode] [sleep_mode] [website] [response_expected]",
        ),
        "set_wifi2_mesh_configuration": (
            "[enable] [root_ip] [root_subnet_mask] [root_gateway] [router_bssid] [group_id] [group_ssid_prefix] [gateway_ip] [gateway_port] [response_expected]",
        ),
        "set_wifi2_mesh_router_password": ("password [response_expected]",),
        "set_wifi2_mesh_router_ssid": ("ssid [response_expected]",),
        "set_wifi2_status_led": ("enabled [response_expected]",),
        "set_wifi_authentication_secret": ("secret [response_expected]",),
        "set_wifi_certificate": ("index data data_length [response_expected]",),
        "set_wifi_configuration": ("ssid connection [ip_address] [subnet_mask] [gateway] [port] [response_expected]",),
        "set_wifi_encryption": (
            "encryption [key_index] [eap_options] [ca_certificate_length] [client_certificate_length] [private_key_length] [response_expected]",
        ),
        "set_wifi_hostname": ("hostname [response_expected]",),
        "set_wifi_power_mode": ("mode [response_expected]",),
        "set_wifi_regulatory_domain": ("domain [response_expected]",),
        "set_wire_mode": ("[mode] [response_expected]",),
        "set_wpa_enterprise_password": ("password [response_expected]",),
        "set_wpa_enterprise_username": ("username [response_expected]",),
        "set_write_firmware_pointer": ("pointer [response_expected]",),
        "simple_get_tag_id": ("index",),
        "simple_get_tag_id_low_level": ("index",),
    },
}


def _name(sensor: dict[str, Any]) -> str:
    """Name a sensor in a message: its label and its id."""
    return f"{sensor.get('label')!r} ({sensor['_id']})"


def _format(call: dict[str, Any]) -> str:
    """Format a function call for a message, e.g. set_status_led_config(config=0)."""
    arguments = [repr(value) for value in call.get("args") or []]
    arguments += [f"{key}={value!r}" for key, value in (call.get("kwargs") or {}).items()]
    return f"{call['function']}({', '.join(arguments)})"


def _bind(parameters: str, args: list[Any], kwargs: dict[str, Any]) -> dict[str, Any] | None:
    """
    Name the arguments of a call.

    Parameters
    ----------
    parameters: str
        The names of the arguments of the function as in PARAMETERS
    args: list
        The arguments passed by position
    kwargs: dict
        The arguments passed by name

    Returns
    -------
    dict or None
        All arguments by their name, or None, if they do not fit the function
    """
    names = [name.strip("[]") for name in parameters.split()]
    required = {name for name in parameters.split() if not name.startswith("[")}
    named = dict(zip(names, args))
    if len(args) > len(names) or named.keys() & kwargs.keys():
        return None
    named |= kwargs
    if not required <= named.keys() <= set(names):
        return None
    # A flag of the protocol. Anything else is the argument of a function with more arguments.
    if not isinstance(named.get("response_expected"), bool | None):
        return None
    return named


def _convert(sensor_type: str, call: Any) -> tuple[Any, list[dict[str, Any]]]:
    """
    Pass the arguments of a function call by name.

    Returns
    -------
    tuple of dict and list of dict
        The new call, and the possible arguments, if they are ambiguous or do not fit (empty). The call is not changed
        in this case.
    """
    if not isinstance(call, dict) or call.get("function") not in PARAMETERS[sensor_type]:
        return call, [{}]
    args, kwargs = call.get("args") or [], dict(call.get("kwargs") or {})
    if call["function"] == "set_debounce_period" and "debounce" in kwargs and "debounce_period" not in kwargs:
        kwargs["debounce_period"] = kwargs.pop("debounce")
    if not args:
        return (call if kwargs == (call.get("kwargs") or {}) else {**call, "kwargs": kwargs}), [{}]

    possible: list[dict[str, Any]] = []
    for parameters in PARAMETERS[sensor_type][call["function"]]:
        named = _bind(parameters, args, kwargs)
        if named is not None and named not in possible:
            possible.append(named)
    if len(possible) != 1:
        return call, possible
    return {**call, "args": [], "kwargs": possible[0]}, possible


async def forward(database: Any, session: Any) -> None:
    """Move the positional arguments of the getters and setters to the keyword arguments."""
    logger = logging.getLogger(__name__)
    problems: list[str] = []
    converted: list[tuple[Any, list[Any]]] = []
    async for sensor in database[SENSOR_COLLECTION].find({"type": {"$in": list(PARAMETERS)}}, session=session):
        calls = sensor.get("on_connect")
        if not isinstance(calls, list):
            continue
        new_calls = []
        for call in calls:
            new_call, possible = _convert(sensor["type"], call)
            new_calls.append(new_call)
            if not possible:
                logger.warning(
                    "The sensor %s calls %s in on_connect, which does not fit the function on any device. The call is"
                    " not changed.",
                    _name(sensor),
                    _format(call),
                )
            elif len(possible) > 1:
                options = " or ".join(_format({"function": call["function"], "kwargs": named}) for named in possible)
                problems.append(
                    f"The sensor {_name(sensor)} calls {_format(call)} in on_connect. Depending on its device, this is"
                    f" {options}."
                )
            elif new_call != call:
                logger.info("The sensor %s calls %s instead of %s.", _name(sensor), _format(new_call), _format(call))
        if new_calls != calls:
            converted.append((sensor["_id"], new_calls))
    if problems:
        raise MigrationError(
            "Cannot pass the arguments of all functions by name, nothing was changed. Pass the arguments of these"
            " calls by name (kwargs) first:\n" + "\n".join(f"  - {problem}" for problem in problems)
        )

    for sensor_id, new_calls in converted:
        await database[SENSOR_COLLECTION].update_one(
            {"_id": sensor_id}, {"$set": {"on_connect": new_calls}}, session=session
        )


def _revert(call: Any) -> Any:
    """Pass the argument of set_debounce_period() by position."""
    if not isinstance(call, dict) or call.get("function") != "set_debounce_period" or call.get("args"):
        return call
    kwargs = dict(call.get("kwargs") or {})
    if "debounce_period" not in kwargs:
        return call
    return {**call, "args": [kwargs.pop("debounce_period")], "kwargs": kwargs}


async def backward(database: Any, session: Any) -> None:
    """Pass the argument of set_debounce_period() by position, because its name depends on the version."""
    sensors = database[SENSOR_COLLECTION]
    query = {"type": "tinkerforge", "on_connect.function": "set_debounce_period"}
    async for sensor in sensors.find(query, session=session):
        calls = [_revert(call) for call in sensor["on_connect"]]
        await sensors.update_one({"_id": sensor["_id"]}, {"$set": {"on_connect": calls}}, session=session)
