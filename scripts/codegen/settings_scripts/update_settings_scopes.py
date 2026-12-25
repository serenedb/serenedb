from .config import SettingsList, VALID_SCOPE_VALUES, write_content_to_file


def generate_scope_code():
    new_entries = []
    new_aliases = []
    for setting in SettingsList:
        if setting.is_generic_setting:
            macro = "DUCKDB_SETTING_CALLBACK" if setting.on_set else "DUCKDB_SETTING"
            if setting.default_function:
                macro += "_DEFAULT"
            new_entries.append([setting.name, f"{macro}({setting.struct_name})"])
        elif setting.scope in VALID_SCOPE_VALUES:  # valid setting_scope values
            new_entries.append([setting.name, f"DUCKDB_{setting.scope}({setting.struct_name})"])
        else:
            raise ValueError(f"Setting {setting.name} has invalid input scope value")
        for alias in setting.aliases:
            new_aliases.append([alias, f"DUCKDB_SETTING_ALIAS(\"{alias}\", {setting.struct_name})"])
    new_entries.sort(key=lambda x: x[0])
    new_aliases.sort(key=lambda x: x[0])
    options = "".join(f"    {x[1]},\n" for x in new_entries)
    aliases = "".join(f"    {x[1]},\n" for x in new_aliases)
    return options, aliases


def generate():
    from .config import SETTINGS_OPTIONS_FILE, SETTINGS_ALIASES_FILE

    options, aliases = generate_scope_code()
    write_content_to_file(options, SETTINGS_OPTIONS_FILE)
    write_content_to_file(aliases, SETTINGS_ALIASES_FILE)


if __name__ == '__main__':
    raise ValueError("Please use 'generate_settings.py' instead of running the individual script(s)")
