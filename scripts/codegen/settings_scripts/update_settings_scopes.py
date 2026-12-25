from .config import SettingsList, VALID_SCOPE_VALUES, write_content_to_file


def generate():
    from .config import SETTINGS_OPTIONS_FILE

    entries = []
    for setting in SettingsList:
        if setting.is_generic_setting:
            macro = "DUCKDB_SETTING_CALLBACK" if setting.on_set else "DUCKDB_SETTING"
            if setting.default_function:
                macro += "_DEFAULT"
        elif setting.scope in VALID_SCOPE_VALUES:
            macro = f"DUCKDB_{setting.scope}"
        else:
            raise ValueError(f"Setting {setting.name} has invalid input scope value")
        entries.append(f"    {macro}({setting.struct_name}),\n")
    write_content_to_file("".join(entries), SETTINGS_OPTIONS_FILE)


if __name__ == '__main__':
    raise ValueError("Please use 'generate_settings.py' instead of running the individual script(s)")
