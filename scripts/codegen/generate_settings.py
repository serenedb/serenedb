from python_helpers import codegen_args
from settings_scripts import parse_and_sort_json_file, update_header_file, update_scopes, update_src_code
from settings_scripts import config

if __name__ == '__main__':
    args = codegen_args("Generate the settings structures, functions and lists from settings.json")
    config.configure(args.root, args.out)
    parse_and_sort_json_file()
    update_header_file()
    update_scopes()
    update_src_code()
