from python_helpers import codegen_args
from settings_scripts import parse_and_sort_json_file, update_header_file, update_scopes, update_src_code
from settings_scripts import config


def settings_arguments(parser):
    parser.add_argument("--settings", nargs="*", default=[], help="the settings.json files of the modules built")


if __name__ == '__main__':
    args = codegen_args("Generate the settings structures, functions and lists from settings.json", settings_arguments)
    config.configure(args.root, args.out, args.settings)
    parse_and_sort_json_file()
    update_header_file()
    update_scopes()
    update_src_code()
