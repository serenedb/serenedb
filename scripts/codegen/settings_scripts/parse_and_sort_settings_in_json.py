import json
from . import config
from .config import Setting, SettingsList


def sort_json_data(paths):
    data = []
    for path in paths:
        with open(path, 'r') as file:
            data.extend(json.load(file))
    return sorted(data, key=lambda x: x['name'])


# parse json data and stores each entry as a settings object in the global list SettingsList
def add_all_settings_to_global_list():
    valid_entries = [
        'name',
        'description',
        'type',
        'scope',
        'internal_setting',
        'on_callbacks',
        'custom_implementation',
        'struct',
        'aliases',
        'default_scope',
        'default_value',
        'default_function',
        'conditional_defaults',
        'is_debug',
        'is_deprecated',
        'no_reset_all',
        'rebind',
        'context',
        'superuser_read',
        'no_show_all',
        'get_local',
    ]

    clear_global_settings_list()
    json_data = sort_json_data(config.JSON_PATHS)
    # store all the settings in the SettingsList
    for entry in json_data:
        for field_entry in entry:
            if field_entry not in valid_entries:
                raise ValueError(
                    f"Found entry unexpected entry \"{field_entry}\" in setting, expected entry to be in {', '.join(valid_entries)}"
                )
        setting = Setting(
            name=entry['name'],
            description=entry['description'],
            sql_type=entry['type'],
            internal_setting=entry.get('internal_setting', entry['name']),
            scope=entry.get('scope', None),
            struct_name=entry.get('struct', ''),
            on_callbacks=entry.get('on_callbacks', []),
            custom_implementation=entry.get('custom_implementation', False),
            aliases=entry.get('aliases', []),
            default_scope=entry.get('default_scope', None),
            default_value=entry.get('default_value', None),
            has_default='default_value' in entry,
            default_function=entry.get('default_function', False),
            conditional_defaults=entry.get('conditional_defaults', None),
            is_debug=entry.get('is_debug', False),
            is_deprecated=entry.get('is_deprecated', False),
            no_reset_all=entry.get('no_reset_all', False),
            rebind=entry.get('rebind', False),
            context=entry.get('context', 'superuser'),
            superuser_read=entry.get('superuser_read', False),
            no_show_all=entry.get('no_show_all', False),
            get_local=entry.get('get_local', False),
        )
        SettingsList.append(setting)


def clear_global_settings_list():
    SettingsList.clear()
