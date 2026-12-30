-- LiteralValues task=values pr=5616
SELECT count(*), sum(i), sum(length(s)) FROM (VALUES
    (0, 'text-000'), (1, 'text-001'), (2, 'text-002'), (3, 'text-003'), (4, 'text-004'),
    (5, 'text-005'), (6, 'text-006'), (7, 'text-007'), (8, 'text-008'), (9, 'text-009'),
    (10, 'text-010'), (11, 'text-011'), (12, 'text-012'), (13, 'text-013'), (14, 'text-014'),
    (15, 'text-015'), (16, 'text-016'), (17, 'text-017'), (18, 'text-018'), (19, 'text-019'),
    (20, 'text-020'), (21, 'text-021'), (22, 'text-022'), (23, 'text-023'), (24, 'text-024'),
    (25, 'text-025'), (26, 'text-026'), (27, 'text-027'), (28, 'text-028'), (29, 'text-029'),
    (30, 'text-030'), (31, 'text-031'), (32, 'text-032'), (33, 'text-033'), (34, 'text-034'),
    (35, 'text-035'), (36, 'text-036'), (37, 'text-037'), (38, 'text-038'), (39, 'text-039'),
    (40, 'text-040'), (41, 'text-041'), (42, 'text-042'), (43, 'text-043'), (44, 'text-044'),
    (45, 'text-045'), (46, 'text-046'), (47, 'text-047'), (48, 'text-048'), (49, 'text-049'),
    (50, 'text-050'), (51, 'text-051'), (52, 'text-052'), (53, 'text-053'), (54, 'text-054'),
    (55, 'text-055'), (56, 'text-056'), (57, 'text-057'), (58, 'text-058'), (59, 'text-059'),
    (60, 'text-060'), (61, 'text-061'), (62, 'text-062'), (63, 'text-063'), (64, 'text-064'),
    (65, 'text-065'), (66, 'text-066'), (67, 'text-067'), (68, 'text-068'), (69, 'text-069'),
    (70, 'text-070'), (71, 'text-071'), (72, 'text-072'), (73, 'text-073'), (74, 'text-074'),
    (75, 'text-075'), (76, 'text-076'), (77, 'text-077'), (78, 'text-078'), (79, 'text-079'),
    (80, 'text-080'), (81, 'text-081'), (82, 'text-082'), (83, 'text-083'), (84, 'text-084'),
    (85, 'text-085'), (86, 'text-086'), (87, 'text-087'), (88, 'text-088'), (89, 'text-089'),
    (90, 'text-090'), (91, 'text-091'), (92, 'text-092'), (93, 'text-093'), (94, 'text-094'),
    (95, 'text-095'), (96, 'text-096'), (97, 'text-097'), (98, 'text-098'), (99, 'text-099'),
    (100, 'text-100'), (101, 'text-101'), (102, 'text-102'), (103, 'text-103'), (104, 'text-104'),
    (105, 'text-105'), (106, 'text-106'), (107, 'text-107'), (108, 'text-108'), (109, 'text-109'),
    (110, 'text-110'), (111, 'text-111'), (112, 'text-112'), (113, 'text-113'), (114, 'text-114'),
    (115, 'text-115'), (116, 'text-116'), (117, 'text-117'), (118, 'text-118'), (119, 'text-119'),
    (120, 'text-120'), (121, 'text-121'), (122, 'text-122'), (123, 'text-123'), (124, 'text-124'),
    (125, 'text-125'), (126, 'text-126'), (127, 'text-127'), (128, 'text-128'), (129, 'text-129'),
    (130, 'text-130'), (131, 'text-131'), (132, 'text-132'), (133, 'text-133'), (134, 'text-134'),
    (135, 'text-135'), (136, 'text-136'), (137, 'text-137'), (138, 'text-138'), (139, 'text-139'),
    (140, 'text-140'), (141, 'text-141'), (142, 'text-142'), (143, 'text-143'), (144, 'text-144'),
    (145, 'text-145'), (146, 'text-146'), (147, 'text-147'), (148, 'text-148'), (149, 'text-149'),
    (150, 'text-150'), (151, 'text-151'), (152, 'text-152'), (153, 'text-153'), (154, 'text-154'),
    (155, 'text-155'), (156, 'text-156'), (157, 'text-157'), (158, 'text-158'), (159, 'text-159'),
    (160, 'text-160'), (161, 'text-161'), (162, 'text-162'), (163, 'text-163'), (164, 'text-164'),
    (165, 'text-165'), (166, 'text-166'), (167, 'text-167'), (168, 'text-168'), (169, 'text-169'),
    (170, 'text-170'), (171, 'text-171'), (172, 'text-172'), (173, 'text-173'), (174, 'text-174'),
    (175, 'text-175'), (176, 'text-176'), (177, 'text-177'), (178, 'text-178'), (179, 'text-179'),
    (180, 'text-180'), (181, 'text-181'), (182, 'text-182'), (183, 'text-183'), (184, 'text-184'),
    (185, 'text-185'), (186, 'text-186'), (187, 'text-187'), (188, 'text-188'), (189, 'text-189'),
    (190, 'text-190'), (191, 'text-191'), (192, 'text-192'), (193, 'text-193'), (194, 'text-194'),
    (195, 'text-195'), (196, 'text-196'), (197, 'text-197'), (198, 'text-198'), (199, 'text-199'),
    (200, 'text-200'), (201, 'text-201'), (202, 'text-202'), (203, 'text-203'), (204, 'text-204'),
    (205, 'text-205'), (206, 'text-206'), (207, 'text-207'), (208, 'text-208'), (209, 'text-209'),
    (210, 'text-210'), (211, 'text-211'), (212, 'text-212'), (213, 'text-213'), (214, 'text-214'),
    (215, 'text-215'), (216, 'text-216'), (217, 'text-217'), (218, 'text-218'), (219, 'text-219'),
    (220, 'text-220'), (221, 'text-221'), (222, 'text-222'), (223, 'text-223'), (224, 'text-224'),
    (225, 'text-225'), (226, 'text-226'), (227, 'text-227'), (228, 'text-228'), (229, 'text-229'),
    (230, 'text-230'), (231, 'text-231'), (232, 'text-232'), (233, 'text-233'), (234, 'text-234'),
    (235, 'text-235'), (236, 'text-236'), (237, 'text-237'), (238, 'text-238'), (239, 'text-239'),
    (240, 'text-240'), (241, 'text-241'), (242, 'text-242'), (243, 'text-243'), (244, 'text-244'),
    (245, 'text-245'), (246, 'text-246'), (247, 'text-247'), (248, 'text-248'), (249, 'text-249'),
    (250, 'text-250'), (251, 'text-251'), (252, 'text-252'), (253, 'text-253'), (254, 'text-254'),
    (255, 'text-255')
) AS vals(i, s);
-- LiteralInsert task=insert_values pr=5616 tx=rollback batch=yes
INSERT INTO literal_import VALUES
    (0, 'text-000'), (1, 'text-001'), (2, 'text-002'), (3, 'text-003'), (4, 'text-004'),
    (5, 'text-005'), (6, 'text-006'), (7, 'text-007'), (8, 'text-008'), (9, 'text-009'),
    (10, 'text-010'), (11, 'text-011'), (12, 'text-012'), (13, 'text-013'), (14, 'text-014'),
    (15, 'text-015'), (16, 'text-016'), (17, 'text-017'), (18, 'text-018'), (19, 'text-019'),
    (20, 'text-020'), (21, 'text-021'), (22, 'text-022'), (23, 'text-023'), (24, 'text-024'),
    (25, 'text-025'), (26, 'text-026'), (27, 'text-027'), (28, 'text-028'), (29, 'text-029'),
    (30, 'text-030'), (31, 'text-031'), (32, 'text-032'), (33, 'text-033'), (34, 'text-034'),
    (35, 'text-035'), (36, 'text-036'), (37, 'text-037'), (38, 'text-038'), (39, 'text-039'),
    (40, 'text-040'), (41, 'text-041'), (42, 'text-042'), (43, 'text-043'), (44, 'text-044'),
    (45, 'text-045'), (46, 'text-046'), (47, 'text-047'), (48, 'text-048'), (49, 'text-049'),
    (50, 'text-050'), (51, 'text-051'), (52, 'text-052'), (53, 'text-053'), (54, 'text-054'),
    (55, 'text-055'), (56, 'text-056'), (57, 'text-057'), (58, 'text-058'), (59, 'text-059'),
    (60, 'text-060'), (61, 'text-061'), (62, 'text-062'), (63, 'text-063'), (64, 'text-064'),
    (65, 'text-065'), (66, 'text-066'), (67, 'text-067'), (68, 'text-068'), (69, 'text-069'),
    (70, 'text-070'), (71, 'text-071'), (72, 'text-072'), (73, 'text-073'), (74, 'text-074'),
    (75, 'text-075'), (76, 'text-076'), (77, 'text-077'), (78, 'text-078'), (79, 'text-079'),
    (80, 'text-080'), (81, 'text-081'), (82, 'text-082'), (83, 'text-083'), (84, 'text-084'),
    (85, 'text-085'), (86, 'text-086'), (87, 'text-087'), (88, 'text-088'), (89, 'text-089'),
    (90, 'text-090'), (91, 'text-091'), (92, 'text-092'), (93, 'text-093'), (94, 'text-094'),
    (95, 'text-095'), (96, 'text-096'), (97, 'text-097'), (98, 'text-098'), (99, 'text-099'),
    (100, 'text-100'), (101, 'text-101'), (102, 'text-102'), (103, 'text-103'), (104, 'text-104'),
    (105, 'text-105'), (106, 'text-106'), (107, 'text-107'), (108, 'text-108'), (109, 'text-109'),
    (110, 'text-110'), (111, 'text-111'), (112, 'text-112'), (113, 'text-113'), (114, 'text-114'),
    (115, 'text-115'), (116, 'text-116'), (117, 'text-117'), (118, 'text-118'), (119, 'text-119'),
    (120, 'text-120'), (121, 'text-121'), (122, 'text-122'), (123, 'text-123'), (124, 'text-124'),
    (125, 'text-125'), (126, 'text-126'), (127, 'text-127'), (128, 'text-128'), (129, 'text-129'),
    (130, 'text-130'), (131, 'text-131'), (132, 'text-132'), (133, 'text-133'), (134, 'text-134'),
    (135, 'text-135'), (136, 'text-136'), (137, 'text-137'), (138, 'text-138'), (139, 'text-139'),
    (140, 'text-140'), (141, 'text-141'), (142, 'text-142'), (143, 'text-143'), (144, 'text-144'),
    (145, 'text-145'), (146, 'text-146'), (147, 'text-147'), (148, 'text-148'), (149, 'text-149'),
    (150, 'text-150'), (151, 'text-151'), (152, 'text-152'), (153, 'text-153'), (154, 'text-154'),
    (155, 'text-155'), (156, 'text-156'), (157, 'text-157'), (158, 'text-158'), (159, 'text-159'),
    (160, 'text-160'), (161, 'text-161'), (162, 'text-162'), (163, 'text-163'), (164, 'text-164'),
    (165, 'text-165'), (166, 'text-166'), (167, 'text-167'), (168, 'text-168'), (169, 'text-169'),
    (170, 'text-170'), (171, 'text-171'), (172, 'text-172'), (173, 'text-173'), (174, 'text-174'),
    (175, 'text-175'), (176, 'text-176'), (177, 'text-177'), (178, 'text-178'), (179, 'text-179'),
    (180, 'text-180'), (181, 'text-181'), (182, 'text-182'), (183, 'text-183'), (184, 'text-184'),
    (185, 'text-185'), (186, 'text-186'), (187, 'text-187'), (188, 'text-188'), (189, 'text-189'),
    (190, 'text-190'), (191, 'text-191'), (192, 'text-192'), (193, 'text-193'), (194, 'text-194'),
    (195, 'text-195'), (196, 'text-196'), (197, 'text-197'), (198, 'text-198'), (199, 'text-199'),
    (200, 'text-200'), (201, 'text-201'), (202, 'text-202'), (203, 'text-203'), (204, 'text-204'),
    (205, 'text-205'), (206, 'text-206'), (207, 'text-207'), (208, 'text-208'), (209, 'text-209'),
    (210, 'text-210'), (211, 'text-211'), (212, 'text-212'), (213, 'text-213'), (214, 'text-214'),
    (215, 'text-215'), (216, 'text-216'), (217, 'text-217'), (218, 'text-218'), (219, 'text-219'),
    (220, 'text-220'), (221, 'text-221'), (222, 'text-222'), (223, 'text-223'), (224, 'text-224'),
    (225, 'text-225'), (226, 'text-226'), (227, 'text-227'), (228, 'text-228'), (229, 'text-229'),
    (230, 'text-230'), (231, 'text-231'), (232, 'text-232'), (233, 'text-233'), (234, 'text-234'),
    (235, 'text-235'), (236, 'text-236'), (237, 'text-237'), (238, 'text-238'), (239, 'text-239'),
    (240, 'text-240'), (241, 'text-241'), (242, 'text-242'), (243, 'text-243'), (244, 'text-244'),
    (245, 'text-245'), (246, 'text-246'), (247, 'text-247'), (248, 'text-248'), (249, 'text-249'),
    (250, 'text-250'), (251, 'text-251'), (252, 'text-252'), (253, 'text-253'), (254, 'text-254'),
    (255, 'text-255');
SELECT count(*), sum(i), sum(length(s)) FROM literal_import;
-- LiteralIn task=integer_in pr=5616
SELECT count(*), sum(id) FROM write_history WHERE id IN (
    0, 269, 538, 807, 52, 321, 590, 859, 104, 373, 642, 911, 156, 425, 694, 963,
    208, 477, 746, 1015, 260, 529, 798, 43, 312, 581, 850, 95, 364, 633, 902, 147,
    416, 685, 954, 199, 468, 737, 1006, 251, 520, 789, 34, 303, 572, 841, 86, 355,
    624, 893, 138, 407, 676, 945, 190, 459, 728, 997, 242, 511, 780, 25, 294, 563,
    832, 77, 346, 615, 884, 129, 398, 667, 936, 181, 450, 719, 988, 233, 502, 771,
    16, 285, 554, 823, 68, 337, 606, 875, 120, 389, 658, 927, 172, 441, 710, 979,
    224, 493, 762, 7, 276, 545, 814, 59, 328, 597, 866, 111, 380, 649, 918, 163,
    432, 701, 970, 215, 484, 753, 1022, 267, 536, 805, 50, 319, 588, 857, 102, 371,
    640, 909, 154, 423, 692, 961, 206, 475, 744, 1013, 258, 527, 796, 41, 310, 579,
    848, 93, 362, 631, 900, 145, 414, 683, 952, 197, 466, 735, 1004, 249, 518, 787,
    32, 301, 570, 839, 84, 353, 622, 891, 136, 405, 674, 943, 188, 457, 726, 995,
    240, 509, 778, 23, 292, 561, 830, 75, 344, 613, 882, 127, 396, 665, 934, 179,
    448, 717, 986, 231, 500, 769, 14, 283, 552, 821, 66, 335, 604, 873, 118, 387,
    656, 925, 170, 439, 708, 977, 222, 491, 760, 5, 274, 543, 812, 57, 326, 595,
    864, 109, 378, 647, 916, 161, 430, 699, 968, 213, 482, 751, 1020, 265, 534, 803,
    48, 317, 586, 855, 100, 369, 638, 907, 152, 421, 690, 959, 204, 473, 742, 1011
);
-- DeleteHistory task=own_deletes pr=5615 tx=rollback batch=yes
DELETE FROM write_history WHERE id = 0;
DELETE FROM write_history WHERE id = 269;
DELETE FROM write_history WHERE id = 538;
DELETE FROM write_history WHERE id = 807;
DELETE FROM write_history WHERE id = 52;
DELETE FROM write_history WHERE id = 321;
DELETE FROM write_history WHERE id = 590;
DELETE FROM write_history WHERE id = 859;
DELETE FROM write_history WHERE id = 104;
DELETE FROM write_history WHERE id = 373;
DELETE FROM write_history WHERE id = 642;
DELETE FROM write_history WHERE id = 911;
DELETE FROM write_history WHERE id = 156;
DELETE FROM write_history WHERE id = 425;
DELETE FROM write_history WHERE id = 694;
DELETE FROM write_history WHERE id = 963;
DELETE FROM write_history WHERE id = 208;
DELETE FROM write_history WHERE id = 477;
DELETE FROM write_history WHERE id = 746;
DELETE FROM write_history WHERE id = 1015;
DELETE FROM write_history WHERE id = 260;
DELETE FROM write_history WHERE id = 529;
DELETE FROM write_history WHERE id = 798;
DELETE FROM write_history WHERE id = 43;
DELETE FROM write_history WHERE id = 312;
DELETE FROM write_history WHERE id = 581;
DELETE FROM write_history WHERE id = 850;
DELETE FROM write_history WHERE id = 95;
DELETE FROM write_history WHERE id = 364;
DELETE FROM write_history WHERE id = 633;
DELETE FROM write_history WHERE id = 902;
DELETE FROM write_history WHERE id = 147;
DELETE FROM write_history WHERE id = 416;
DELETE FROM write_history WHERE id = 685;
DELETE FROM write_history WHERE id = 954;
DELETE FROM write_history WHERE id = 199;
DELETE FROM write_history WHERE id = 468;
DELETE FROM write_history WHERE id = 737;
DELETE FROM write_history WHERE id = 1006;
DELETE FROM write_history WHERE id = 251;
DELETE FROM write_history WHERE id = 520;
DELETE FROM write_history WHERE id = 789;
DELETE FROM write_history WHERE id = 34;
DELETE FROM write_history WHERE id = 303;
DELETE FROM write_history WHERE id = 572;
DELETE FROM write_history WHERE id = 841;
DELETE FROM write_history WHERE id = 86;
DELETE FROM write_history WHERE id = 355;
DELETE FROM write_history WHERE id = 624;
DELETE FROM write_history WHERE id = 893;
DELETE FROM write_history WHERE id = 138;
DELETE FROM write_history WHERE id = 407;
DELETE FROM write_history WHERE id = 676;
DELETE FROM write_history WHERE id = 945;
DELETE FROM write_history WHERE id = 190;
DELETE FROM write_history WHERE id = 459;
DELETE FROM write_history WHERE id = 728;
DELETE FROM write_history WHERE id = 997;
DELETE FROM write_history WHERE id = 242;
DELETE FROM write_history WHERE id = 511;
DELETE FROM write_history WHERE id = 780;
DELETE FROM write_history WHERE id = 25;
DELETE FROM write_history WHERE id = 294;
DELETE FROM write_history WHERE id = 563;
DELETE FROM write_history WHERE id = 832;
DELETE FROM write_history WHERE id = 77;
DELETE FROM write_history WHERE id = 346;
DELETE FROM write_history WHERE id = 615;
DELETE FROM write_history WHERE id = 884;
DELETE FROM write_history WHERE id = 129;
DELETE FROM write_history WHERE id = 398;
DELETE FROM write_history WHERE id = 667;
DELETE FROM write_history WHERE id = 936;
DELETE FROM write_history WHERE id = 181;
DELETE FROM write_history WHERE id = 450;
DELETE FROM write_history WHERE id = 719;
DELETE FROM write_history WHERE id = 988;
DELETE FROM write_history WHERE id = 233;
DELETE FROM write_history WHERE id = 502;
DELETE FROM write_history WHERE id = 771;
DELETE FROM write_history WHERE id = 16;
DELETE FROM write_history WHERE id = 285;
DELETE FROM write_history WHERE id = 554;
DELETE FROM write_history WHERE id = 823;
DELETE FROM write_history WHERE id = 68;
DELETE FROM write_history WHERE id = 337;
DELETE FROM write_history WHERE id = 606;
DELETE FROM write_history WHERE id = 875;
DELETE FROM write_history WHERE id = 120;
DELETE FROM write_history WHERE id = 389;
DELETE FROM write_history WHERE id = 658;
DELETE FROM write_history WHERE id = 927;
DELETE FROM write_history WHERE id = 172;
DELETE FROM write_history WHERE id = 441;
DELETE FROM write_history WHERE id = 710;
DELETE FROM write_history WHERE id = 979;
DELETE FROM write_history WHERE id = 224;
DELETE FROM write_history WHERE id = 493;
DELETE FROM write_history WHERE id = 762;
DELETE FROM write_history WHERE id = 7;
DELETE FROM write_history WHERE id = 276;
DELETE FROM write_history WHERE id = 545;
DELETE FROM write_history WHERE id = 814;
DELETE FROM write_history WHERE id = 59;
DELETE FROM write_history WHERE id = 328;
DELETE FROM write_history WHERE id = 597;
DELETE FROM write_history WHERE id = 866;
DELETE FROM write_history WHERE id = 111;
DELETE FROM write_history WHERE id = 380;
DELETE FROM write_history WHERE id = 649;
DELETE FROM write_history WHERE id = 918;
DELETE FROM write_history WHERE id = 163;
DELETE FROM write_history WHERE id = 432;
DELETE FROM write_history WHERE id = 701;
DELETE FROM write_history WHERE id = 970;
DELETE FROM write_history WHERE id = 215;
DELETE FROM write_history WHERE id = 484;
DELETE FROM write_history WHERE id = 753;
DELETE FROM write_history WHERE id = 1022;
DELETE FROM write_history WHERE id = 267;
DELETE FROM write_history WHERE id = 536;
DELETE FROM write_history WHERE id = 805;
DELETE FROM write_history WHERE id = 50;
DELETE FROM write_history WHERE id = 319;
DELETE FROM write_history WHERE id = 588;
DELETE FROM write_history WHERE id = 857;
DELETE FROM write_history WHERE id = 102;
DELETE FROM write_history WHERE id = 371;
DELETE FROM write_history WHERE id = 640;
DELETE FROM write_history WHERE id = 909;
DELETE FROM write_history WHERE id = 154;
DELETE FROM write_history WHERE id = 423;
DELETE FROM write_history WHERE id = 692;
DELETE FROM write_history WHERE id = 961;
DELETE FROM write_history WHERE id = 206;
DELETE FROM write_history WHERE id = 475;
DELETE FROM write_history WHERE id = 744;
DELETE FROM write_history WHERE id = 1013;
DELETE FROM write_history WHERE id = 258;
DELETE FROM write_history WHERE id = 527;
DELETE FROM write_history WHERE id = 796;
DELETE FROM write_history WHERE id = 41;
DELETE FROM write_history WHERE id = 310;
DELETE FROM write_history WHERE id = 579;
DELETE FROM write_history WHERE id = 848;
DELETE FROM write_history WHERE id = 93;
DELETE FROM write_history WHERE id = 362;
DELETE FROM write_history WHERE id = 631;
DELETE FROM write_history WHERE id = 900;
DELETE FROM write_history WHERE id = 145;
DELETE FROM write_history WHERE id = 414;
DELETE FROM write_history WHERE id = 683;
DELETE FROM write_history WHERE id = 952;
DELETE FROM write_history WHERE id = 197;
DELETE FROM write_history WHERE id = 466;
DELETE FROM write_history WHERE id = 735;
DELETE FROM write_history WHERE id = 1004;
DELETE FROM write_history WHERE id = 249;
DELETE FROM write_history WHERE id = 518;
DELETE FROM write_history WHERE id = 787;
DELETE FROM write_history WHERE id = 32;
DELETE FROM write_history WHERE id = 301;
DELETE FROM write_history WHERE id = 570;
DELETE FROM write_history WHERE id = 839;
DELETE FROM write_history WHERE id = 84;
DELETE FROM write_history WHERE id = 353;
DELETE FROM write_history WHERE id = 622;
DELETE FROM write_history WHERE id = 891;
DELETE FROM write_history WHERE id = 136;
DELETE FROM write_history WHERE id = 405;
DELETE FROM write_history WHERE id = 674;
DELETE FROM write_history WHERE id = 943;
DELETE FROM write_history WHERE id = 188;
DELETE FROM write_history WHERE id = 457;
DELETE FROM write_history WHERE id = 726;
DELETE FROM write_history WHERE id = 995;
DELETE FROM write_history WHERE id = 240;
DELETE FROM write_history WHERE id = 509;
DELETE FROM write_history WHERE id = 778;
DELETE FROM write_history WHERE id = 23;
DELETE FROM write_history WHERE id = 292;
DELETE FROM write_history WHERE id = 561;
DELETE FROM write_history WHERE id = 830;
DELETE FROM write_history WHERE id = 75;
DELETE FROM write_history WHERE id = 344;
DELETE FROM write_history WHERE id = 613;
DELETE FROM write_history WHERE id = 882;
DELETE FROM write_history WHERE id = 127;
DELETE FROM write_history WHERE id = 396;
DELETE FROM write_history WHERE id = 665;
DELETE FROM write_history WHERE id = 934;
DELETE FROM write_history WHERE id = 179;
DELETE FROM write_history WHERE id = 448;
DELETE FROM write_history WHERE id = 717;
DELETE FROM write_history WHERE id = 986;
DELETE FROM write_history WHERE id = 231;
DELETE FROM write_history WHERE id = 500;
DELETE FROM write_history WHERE id = 769;
DELETE FROM write_history WHERE id = 14;
DELETE FROM write_history WHERE id = 283;
DELETE FROM write_history WHERE id = 552;
DELETE FROM write_history WHERE id = 821;
DELETE FROM write_history WHERE id = 66;
DELETE FROM write_history WHERE id = 335;
DELETE FROM write_history WHERE id = 604;
DELETE FROM write_history WHERE id = 873;
DELETE FROM write_history WHERE id = 118;
DELETE FROM write_history WHERE id = 387;
DELETE FROM write_history WHERE id = 656;
DELETE FROM write_history WHERE id = 925;
DELETE FROM write_history WHERE id = 170;
DELETE FROM write_history WHERE id = 439;
DELETE FROM write_history WHERE id = 708;
DELETE FROM write_history WHERE id = 977;
DELETE FROM write_history WHERE id = 222;
DELETE FROM write_history WHERE id = 491;
DELETE FROM write_history WHERE id = 760;
DELETE FROM write_history WHERE id = 5;
DELETE FROM write_history WHERE id = 274;
DELETE FROM write_history WHERE id = 543;
DELETE FROM write_history WHERE id = 812;
DELETE FROM write_history WHERE id = 57;
DELETE FROM write_history WHERE id = 326;
DELETE FROM write_history WHERE id = 595;
DELETE FROM write_history WHERE id = 864;
DELETE FROM write_history WHERE id = 109;
DELETE FROM write_history WHERE id = 378;
DELETE FROM write_history WHERE id = 647;
DELETE FROM write_history WHERE id = 916;
DELETE FROM write_history WHERE id = 161;
DELETE FROM write_history WHERE id = 430;
DELETE FROM write_history WHERE id = 699;
DELETE FROM write_history WHERE id = 968;
DELETE FROM write_history WHERE id = 213;
DELETE FROM write_history WHERE id = 482;
DELETE FROM write_history WHERE id = 751;
DELETE FROM write_history WHERE id = 1020;
DELETE FROM write_history WHERE id = 265;
DELETE FROM write_history WHERE id = 534;
DELETE FROM write_history WHERE id = 803;
DELETE FROM write_history WHERE id = 48;
DELETE FROM write_history WHERE id = 317;
DELETE FROM write_history WHERE id = 586;
DELETE FROM write_history WHERE id = 855;
DELETE FROM write_history WHERE id = 100;
DELETE FROM write_history WHERE id = 369;
DELETE FROM write_history WHERE id = 638;
DELETE FROM write_history WHERE id = 907;
DELETE FROM write_history WHERE id = 152;
DELETE FROM write_history WHERE id = 421;
DELETE FROM write_history WHERE id = 690;
DELETE FROM write_history WHERE id = 959;
DELETE FROM write_history WHERE id = 204;
DELETE FROM write_history WHERE id = 473;
DELETE FROM write_history WHERE id = 742;
DELETE FROM write_history WHERE id = 1011;
SELECT count(*), sum(id) FROM write_history;
-- ExecuteGeneric task=generic_parameters pr=5618
DEALLOCATE ALL;
PREPARE exec_generic (
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT
) AS SELECT concat(
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
    $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
    $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
    $41, $42, $43, $44, $45, $46, $47, $48, $49, $50,
    $51, $52, $53, $54, $55, $56, $57, $58, $59, $60,
    $61, $62, $63, $64, $65, $66, $67, $68, $69, $70,
    $71, $72, $73, $74, $75, $76, $77, $78, $79, $80,
    $81, $82, $83, $84, $85, $86, $87, $88, $89, $90,
    $91, $92, $93, $94, $95, $96, $97, $98, $99, $100
) AS payload;
PREPARE exec_custom (
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT
) AS SELECT concat(
    strftime(DATE '2000-02-29', $1), $2, $3, $4, $5, $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
    $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
    $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
    $41, $42, $43, $44, $45, $46, $47, $48, $49, $50,
    $51, $52, $53, $54, $55, $56, $57, $58, $59, $60,
    $61, $62, $63, $64, $65, $66, $67, $68, $69, $70,
    $71, $72, $73, $74, $75, $76, $77, $78, $79, $80,
    $81, $82, $83, $84, $85, $86, $87, $88, $89, $90,
    $91, $92, $93, $94, $95, $96, $97, $98, $99, $100
) AS payload;
EXECUTE exec_generic(
    '%Y', 'parameter-value-002', 'parameter-value-003', 'parameter-value-004',
    'parameter-value-005', 'parameter-value-006', 'parameter-value-007', 'parameter-value-008',
    'parameter-value-009', 'parameter-value-010', 'parameter-value-011', 'parameter-value-012',
    'parameter-value-013', 'parameter-value-014', 'parameter-value-015', 'parameter-value-016',
    'parameter-value-017', 'parameter-value-018', 'parameter-value-019', 'parameter-value-020',
    'parameter-value-021', 'parameter-value-022', 'parameter-value-023', 'parameter-value-024',
    'parameter-value-025', 'parameter-value-026', 'parameter-value-027', 'parameter-value-028',
    'parameter-value-029', 'parameter-value-030', 'parameter-value-031', 'parameter-value-032',
    'parameter-value-033', 'parameter-value-034', 'parameter-value-035', 'parameter-value-036',
    'parameter-value-037', 'parameter-value-038', 'parameter-value-039', 'parameter-value-040',
    'parameter-value-041', 'parameter-value-042', 'parameter-value-043', 'parameter-value-044',
    'parameter-value-045', 'parameter-value-046', 'parameter-value-047', 'parameter-value-048',
    'parameter-value-049', 'parameter-value-050', 'parameter-value-051', 'parameter-value-052',
    'parameter-value-053', 'parameter-value-054', 'parameter-value-055', 'parameter-value-056',
    'parameter-value-057', 'parameter-value-058', 'parameter-value-059', 'parameter-value-060',
    'parameter-value-061', 'parameter-value-062', 'parameter-value-063', 'parameter-value-064',
    'parameter-value-065', 'parameter-value-066', 'parameter-value-067', 'parameter-value-068',
    'parameter-value-069', 'parameter-value-070', 'parameter-value-071', 'parameter-value-072',
    'parameter-value-073', 'parameter-value-074', 'parameter-value-075', 'parameter-value-076',
    'parameter-value-077', 'parameter-value-078', 'parameter-value-079', 'parameter-value-080',
    'parameter-value-081', 'parameter-value-082', 'parameter-value-083', 'parameter-value-084',
    'parameter-value-085', 'parameter-value-086', 'parameter-value-087', 'parameter-value-088',
    'parameter-value-089', 'parameter-value-090', 'parameter-value-091', 'parameter-value-092',
    'parameter-value-093', 'parameter-value-094', 'parameter-value-095', 'parameter-value-096',
    'parameter-value-097', 'parameter-value-098', 'parameter-value-099', 'parameter-value-100'
);
-- ExecuteCustom task=custom_parameters pr=5618
DEALLOCATE ALL;
PREPARE exec_generic (
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT
) AS SELECT concat(
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
    $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
    $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
    $41, $42, $43, $44, $45, $46, $47, $48, $49, $50,
    $51, $52, $53, $54, $55, $56, $57, $58, $59, $60,
    $61, $62, $63, $64, $65, $66, $67, $68, $69, $70,
    $71, $72, $73, $74, $75, $76, $77, $78, $79, $80,
    $81, $82, $83, $84, $85, $86, $87, $88, $89, $90,
    $91, $92, $93, $94, $95, $96, $97, $98, $99, $100
) AS payload;
PREPARE exec_custom (
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT,
    TEXT, TEXT, TEXT, TEXT
) AS SELECT concat(
    strftime(DATE '2000-02-29', $1), $2, $3, $4, $5, $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
    $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
    $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
    $41, $42, $43, $44, $45, $46, $47, $48, $49, $50,
    $51, $52, $53, $54, $55, $56, $57, $58, $59, $60,
    $61, $62, $63, $64, $65, $66, $67, $68, $69, $70,
    $71, $72, $73, $74, $75, $76, $77, $78, $79, $80,
    $81, $82, $83, $84, $85, $86, $87, $88, $89, $90,
    $91, $92, $93, $94, $95, $96, $97, $98, $99, $100
) AS payload;
EXECUTE exec_custom(
    '%Y', 'parameter-value-002', 'parameter-value-003', 'parameter-value-004',
    'parameter-value-005', 'parameter-value-006', 'parameter-value-007', 'parameter-value-008',
    'parameter-value-009', 'parameter-value-010', 'parameter-value-011', 'parameter-value-012',
    'parameter-value-013', 'parameter-value-014', 'parameter-value-015', 'parameter-value-016',
    'parameter-value-017', 'parameter-value-018', 'parameter-value-019', 'parameter-value-020',
    'parameter-value-021', 'parameter-value-022', 'parameter-value-023', 'parameter-value-024',
    'parameter-value-025', 'parameter-value-026', 'parameter-value-027', 'parameter-value-028',
    'parameter-value-029', 'parameter-value-030', 'parameter-value-031', 'parameter-value-032',
    'parameter-value-033', 'parameter-value-034', 'parameter-value-035', 'parameter-value-036',
    'parameter-value-037', 'parameter-value-038', 'parameter-value-039', 'parameter-value-040',
    'parameter-value-041', 'parameter-value-042', 'parameter-value-043', 'parameter-value-044',
    'parameter-value-045', 'parameter-value-046', 'parameter-value-047', 'parameter-value-048',
    'parameter-value-049', 'parameter-value-050', 'parameter-value-051', 'parameter-value-052',
    'parameter-value-053', 'parameter-value-054', 'parameter-value-055', 'parameter-value-056',
    'parameter-value-057', 'parameter-value-058', 'parameter-value-059', 'parameter-value-060',
    'parameter-value-061', 'parameter-value-062', 'parameter-value-063', 'parameter-value-064',
    'parameter-value-065', 'parameter-value-066', 'parameter-value-067', 'parameter-value-068',
    'parameter-value-069', 'parameter-value-070', 'parameter-value-071', 'parameter-value-072',
    'parameter-value-073', 'parameter-value-074', 'parameter-value-075', 'parameter-value-076',
    'parameter-value-077', 'parameter-value-078', 'parameter-value-079', 'parameter-value-080',
    'parameter-value-081', 'parameter-value-082', 'parameter-value-083', 'parameter-value-084',
    'parameter-value-085', 'parameter-value-086', 'parameter-value-087', 'parameter-value-088',
    'parameter-value-089', 'parameter-value-090', 'parameter-value-091', 'parameter-value-092',
    'parameter-value-093', 'parameter-value-094', 'parameter-value-095', 'parameter-value-096',
    'parameter-value-097', 'parameter-value-098', 'parameter-value-099', 'parameter-value-100'
);
